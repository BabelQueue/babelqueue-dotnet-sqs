using Amazon.SQS;
using Amazon.SQS.Model;
using BabelQueue;
using BabelQueue.Sqs;
using Moq;
using Xunit;

namespace BabelQueue.Sqs.Tests;

public sealed class SqsConsumerTests
{
    private const string Url = "https://sqs.eu-central-1.amazonaws.com/123456789012/orders";

    private static Mock<IAmazonSQS> MockReceiving(Message? message)
    {
        var mock = new Mock<IAmazonSQS>();
        mock.Setup(c => c.ReceiveMessageAsync(It.IsAny<ReceiveMessageRequest>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new ReceiveMessageResponse
            {
                Messages = message is null ? new List<Message>() : new List<Message> { message },
            });
        mock.Setup(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new DeleteMessageResponse());
        return mock;
    }

    private static Message Seed(string body, int receiveCount) => new()
    {
        Body = body,
        ReceiptHandle = "rh-1",
        Attributes = new Dictionary<string, string> { ["ApproximateReceiveCount"] = receiveCount.ToString(System.Globalization.CultureInfo.InvariantCulture) },
    };

    private static string Envelope(int attempts = 0)
    {
        var env = EnvelopeCodec.Make("urn:babel:orders:created", new Dictionary<string, object?> { ["order_id"] = 7 }, "orders");
        return EnvelopeCodec.Encode(env with { Attempts = attempts });
    }

    [Fact]
    public async Task RoutesValidMessageThenDeletes()
    {
        var mock = MockReceiving(Seed(Envelope(), 1));
        Envelope? seen = null;

        var handlers = new Dictionary<string, BabelHandler>
        {
            ["urn:babel:orders:created"] = (env, _, _) => { seen = env; return Task.CompletedTask; },
        };
        var processed = await new SqsConsumer(mock.Object, Url, handlers).PollAsync();

        Assert.Equal(1, processed);
        Assert.Equal("urn:babel:orders:created", seen!.Job);
        mock.Verify(c => c.DeleteMessageAsync(It.Is<DeleteMessageRequest>(r => r.ReceiptHandle == "rh-1"), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task ReconcilesAttemptsFromReceiveCount()
    {
        var mock = MockReceiving(Seed(Envelope(), 3)); // 3rd delivery -> attempts 2
        var attempts = -1;
        var handlers = new Dictionary<string, BabelHandler>
        {
            ["urn:babel:orders:created"] = (env, _, _) => { attempts = env.Attempts; return Task.CompletedTask; },
        };
        await new SqsConsumer(mock.Object, Url, handlers).PollAsync();
        Assert.Equal(2, attempts);
    }

    [Fact]
    public async Task NeverLowersRuntimeAttempts()
    {
        var mock = MockReceiving(Seed(Envelope(attempts: 5), 1));
        var attempts = -1;
        var handlers = new Dictionary<string, BabelHandler>
        {
            ["urn:babel:orders:created"] = (env, _, _) => { attempts = env.Attempts; return Task.CompletedTask; },
        };
        await new SqsConsumer(mock.Object, Url, handlers).PollAsync();
        Assert.Equal(5, attempts);
    }

    [Fact]
    public async Task ThrowingHandlerReleasesViaChangeVisibilityAndReportsOnError()
    {
        var mock = MockReceiving(Seed(Envelope(), 1));
        Exception? captured = null;
        var handlers = new Dictionary<string, BabelHandler>
        {
            ["urn:babel:orders:created"] = (_, _, _) => throw new InvalidOperationException("boom"),
        };
        var options = new SqsConsumerOptions { OnError = (e, _, _) => captured = e };

        await new SqsConsumer(mock.Object, Url, handlers, options).PollAsync();

        Assert.IsType<InvalidOperationException>(captured);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
        mock.Verify(c => c.ChangeMessageVisibilityAsync(
            It.Is<ChangeMessageVisibilityRequest>(r => r.QueueUrl == Url && r.ReceiptHandle == "rh-1" && r.VisibilityTimeout == 0),
            It.IsAny<CancellationToken>()), Times.Once);
    }

    [Theory]
    [InlineData(30, 30)]
    [InlineData(-5, 0)]
    [InlineData(99999, 43200)]
    public async Task ReleaseBackoffIsClampedToSqsVisibilityRange(int backoff, int expected)
    {
        var mock = MockReceiving(Seed(Envelope(), 2));
        var handlers = new Dictionary<string, BabelHandler>
        {
            ["urn:babel:orders:created"] = (_, _, _) => throw new InvalidOperationException("boom"),
        };
        var options = new SqsConsumerOptions { RetryBackoffSeconds = backoff };

        await new SqsConsumer(mock.Object, Url, handlers, options).PollAsync();

        mock.Verify(c => c.ChangeMessageVisibilityAsync(
            It.Is<ChangeMessageVisibilityRequest>(r => r.VisibilityTimeout == expected),
            It.IsAny<CancellationToken>()), Times.Once);
    }

    [Theory]
    [InlineData(1, 1)]
    [InlineData(2, 2)]
    [InlineData(4, 8)]
    [InlineData(8, 10)]
    public async Task ReleaseBackoffGrowsExponentiallyUpToTheCap(int receiveCount, int expected)
    {
        var mock = MockReceiving(Seed(Envelope(), receiveCount));
        var handlers = new Dictionary<string, BabelHandler>
        {
            ["urn:babel:orders:created"] = (_, _, _) => throw new InvalidOperationException("boom"),
        };
        var options = new SqsConsumerOptions { RetryBackoff = 1, RetryBackoffMultiplier = 2, RetryBackoffMax = 10 };

        await new SqsConsumer(mock.Object, Url, handlers, options).PollAsync();

        mock.Verify(c => c.ChangeMessageVisibilityAsync(
            It.Is<ChangeMessageVisibilityRequest>(r => r.VisibilityTimeout == expected),
            It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task FullJitterStaysWithinTheDeterministicDelay()
    {
        var mock = MockReceiving(Seed(Envelope(), 1));
        var handlers = new Dictionary<string, BabelHandler>
        {
            ["urn:babel:orders:created"] = (_, _, _) => throw new InvalidOperationException("boom"),
        };
        var options = new SqsConsumerOptions { RetryBackoff = 30, RetryJitter = "full" };

        await new SqsConsumer(mock.Object, Url, handlers, options).PollAsync();

        mock.Verify(c => c.ChangeMessageVisibilityAsync(
            It.Is<ChangeMessageVisibilityRequest>(r => r.VisibilityTimeout >= 0 && r.VisibilityTimeout <= 30),
            It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public void RetryBackoffSecondsIsAnAliasOfRetryBackoff()
    {
        var options = new SqsConsumerOptions { RetryBackoffSeconds = 30 };
        Assert.Equal(30, options.RetryBackoff);
        options.RetryBackoff = 2.5;
        Assert.Equal(3, options.RetryBackoffSeconds);
        options.RetryBackoffSeconds = -5;
        Assert.Equal(0, options.RetryBackoff);
    }

    [Fact]
    public void InvalidBackoffOptionsAreRejectedByTheConstructor()
    {
        var mock = new Mock<IAmazonSQS>();
        var handlers = new Dictionary<string, BabelHandler>();
        Assert.Throws<ArgumentException>(() => new SqsConsumer(mock.Object, Url, handlers, new SqsConsumerOptions { RetryBackoffMultiplier = 0 }));
        Assert.Throws<ArgumentException>(() => new SqsConsumer(mock.Object, Url, handlers, new SqsConsumerOptions { RetryBackoffMax = -1 }));
        Assert.Throws<ArgumentException>(() => new SqsConsumer(mock.Object, Url, handlers, new SqsConsumerOptions { RetryJitter = "equal" }));
    }

    [Fact]
    public async Task ReleaseWithoutReceiptHandleIsSkipped()
    {
        var message = Seed(Envelope(), 1);
        message.ReceiptHandle = null;
        var mock = MockReceiving(message);
        var handlers = new Dictionary<string, BabelHandler>
        {
            ["urn:babel:orders:created"] = (_, _, _) => throw new InvalidOperationException("boom"),
        };

        await new SqsConsumer(mock.Object, Url, handlers).PollAsync();

        mock.Verify(c => c.ChangeMessageVisibilityAsync(It.IsAny<ChangeMessageVisibilityRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task UnknownUrnReleaseStrategyChangesVisibility()
    {
        var mock = MockReceiving(Seed(Envelope(), 1));
        var options = new SqsConsumerOptions
        {
            UnknownUrnStrategy = UnknownUrnStrategy.Release,
            UnknownUrnReleaseDelaySeconds = 12,
        };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        mock.Verify(c => c.ChangeMessageVisibilityAsync(
            It.Is<ChangeMessageVisibilityRequest>(r => r.ReceiptHandle == "rh-1" && r.VisibilityTimeout == 12),
            It.IsAny<CancellationToken>()), Times.Once);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task UnknownUrnReleaseDefaultsToZeroSeconds()
    {
        var mock = MockReceiving(Seed(Envelope(), 1));
        var options = new SqsConsumerOptions { UnknownUrnStrategy = UnknownUrnStrategy.Release };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        mock.Verify(c => c.ChangeMessageVisibilityAsync(
            It.Is<ChangeMessageVisibilityRequest>(r => r.VisibilityTimeout == 0),
            It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task UnknownUrnDeleteStrategyDeletes()
    {
        var mock = MockReceiving(Seed(Envelope(), 1));
        var options = new SqsConsumerOptions { UnknownUrnStrategy = UnknownUrnStrategy.Delete };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        mock.Verify(c => c.DeleteMessageAsync(It.Is<DeleteMessageRequest>(r => r.ReceiptHandle == "rh-1"), It.IsAny<CancellationToken>()), Times.Once);
        mock.Verify(c => c.ChangeMessageVisibilityAsync(It.IsAny<ChangeMessageVisibilityRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task UnknownUrnDeadLetterStrategySendsToDlqThenDeletes()
    {
        const string dlq = Url + ".dlq";
        var mock = MockReceiving(Seed(Envelope(), 1));
        SendMessageRequest? sent = null;
        mock.Setup(c => c.SendMessageAsync(It.IsAny<SendMessageRequest>(), It.IsAny<CancellationToken>()))
            .Callback<SendMessageRequest, CancellationToken>((r, _) => sent = r)
            .ReturnsAsync(new SendMessageResponse());
        var options = new SqsConsumerOptions
        {
            UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter,
            DeadLetterQueueUrl = dlq,
        };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.NotNull(sent);
        Assert.Equal(dlq, sent!.QueueUrl);
        var dead = EnvelopeCodec.Decode(sent.MessageBody);
        Assert.Equal("unknown_urn", dead.DeadLetter!.Reason);
        Assert.Equal("orders", dead.DeadLetter.OriginalQueue);
        Assert.Equal("urn:babel:orders:created", sent.MessageAttributes["bq-job"].StringValue);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task UnknownUrnDeadLetterWithoutDlqDegradesToDelete()
    {
        var mock = MockReceiving(Seed(Envelope(), 1));
        var options = new SqsConsumerOptions { UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        mock.Verify(c => c.SendMessageAsync(It.IsAny<SendMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task DeadLetteredMessageCarriesUnknownKeys()
    {
        const string dlq = Url + ".dlq";
        var body = Envelope().Replace("\"attempts\":0", "\"attempts\":0,\"extra_top\":{\"k\":[1,2]}", StringComparison.Ordinal);
        var mock = MockReceiving(Seed(body, 1));
        SendMessageRequest? sent = null;
        mock.Setup(c => c.SendMessageAsync(It.IsAny<SendMessageRequest>(), It.IsAny<CancellationToken>()))
            .Callback<SendMessageRequest, CancellationToken>((r, _) => sent = r)
            .ReturnsAsync(new SendMessageResponse());
        var options = new SqsConsumerOptions { UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter, DeadLetterQueueUrl = dlq };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Contains("\"extra_top\":{\"k\":[1,2]}", sent!.MessageBody, StringComparison.Ordinal);
    }

    [Fact]
    public async Task NonConformantEnvelopeReportsOnError()
    {
        var mock = MockReceiving(Seed("{\"not\":\"an envelope\"}", 1));
        Exception? captured = null;
        var options = new SqsConsumerOptions { OnError = (e, _, _) => captured = e };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.IsType<BabelQueueException>(captured);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    private static Message WithSchemaVersion(string body, string? version)
    {
        var message = Seed(body, 1);
        if (version is not null)
        {
            message.MessageAttributes = new Dictionary<string, MessageAttributeValue>
            {
                ["bq-schema-version"] = new() { DataType = "String", StringValue = version },
            };
        }

        return message;
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" \t")]
    [InlineData("1")]
    public async Task SchemaVersionGateLetsAbsentBlankOrSupportedVersionThrough(string? version)
    {
        var mock = MockReceiving(WithSchemaVersion(Envelope(), version));
        var calls = 0;
        var handlers = new Dictionary<string, BabelHandler>
        {
            ["urn:babel:orders:created"] = (_, _, _) => { calls++; return Task.CompletedTask; },
        };

        await new SqsConsumer(mock.Object, Url, handlers).PollAsync();

        Assert.Equal(1, calls);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Theory]
    [InlineData("2")]
    [InlineData("x")]
    [InlineData(" 1")]
    public async Task UnsupportedSchemaVersionIsRejectedWithoutDecodingOrSettling(string version)
    {
        // The body is not valid JSON: if the gate decoded it first, Decode would throw instead of
        // OnError receiving the gate's exception — so a clean OnError proves the body was never decoded.
        var mock = MockReceiving(WithSchemaVersion("{ this is not json", version));
        Exception? captured = null;
        Envelope? capturedEnvelope = null;
        var calls = 0;
        var options = new SqsConsumerOptions { OnError = (e, env, _) => { captured = e; capturedEnvelope = env; } };
        var handlers = new Dictionary<string, BabelHandler>
        {
            ["urn:babel:orders:created"] = (_, _, _) => { calls++; return Task.CompletedTask; },
        };

        var processed = await new SqsConsumer(mock.Object, Url, handlers, options).PollAsync();

        Assert.Equal(1, processed);
        Assert.Equal(0, calls);
        Assert.IsType<BabelQueueException>(captured);
        Assert.Contains("bq-schema-version", captured!.Message, StringComparison.Ordinal);
        Assert.Null(capturedEnvelope!.Job);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
        mock.Verify(c => c.ChangeMessageVisibilityAsync(It.IsAny<ChangeMessageVisibilityRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    private const string Dlq = Url + ".dlq";

    private static (Mock<IAmazonSQS> Mock, List<SendMessageRequest> Sent) MockWithDlq(Message message, Exception? sendFailure = null)
    {
        var mock = MockReceiving(message);
        var sent = new List<SendMessageRequest>();
        var setup = mock.Setup(c => c.SendMessageAsync(It.IsAny<SendMessageRequest>(), It.IsAny<CancellationToken>()));
        if (sendFailure is not null)
        {
            setup.ThrowsAsync(sendFailure);
        }
        else
        {
            setup.Callback<SendMessageRequest, CancellationToken>((r, _) => sent.Add(r)).ReturnsAsync(new SendMessageResponse());
        }

        return (mock, sent);
    }

    private static Dictionary<string, BabelHandler> CountingHandler(Action onCall) => new()
    {
        ["urn:babel:orders:created"] = (_, _, _) => { onCall(); return Task.CompletedTask; },
    };

    [Theory]
    [InlineData(UnknownUrnStrategy.Fail)]
    [InlineData(UnknownUrnStrategy.Release)]
    [InlineData(UnknownUrnStrategy.DeadLetter)]
    public async Task VersionGatedMessageIsWrittenRawToTheDlqThenDeletedOnTheFirstDelivery(string strategy)
    {
        // ApproximateReceiveCount 9: the gate applies whatever the counters say, and the body is copied as received.
        var body = "{\n  \"meta\": {\"schema_version\": 2}, \"job\": \"urn:babel:orders:created\"\n}\n";
        var message = WithSchemaVersion(body, "2");
        message.Attributes["ApproximateReceiveCount"] = "9";
        var (mock, sent) = MockWithDlq(message);
        var calls = 0;
        var options = new SqsConsumerOptions { UnknownUrnStrategy = strategy, DeadLetterQueueUrl = Dlq };

        await new SqsConsumer(mock.Object, Url, CountingHandler(() => calls++), options).PollAsync();

        Assert.Equal(0, calls);
        var record = Assert.Single(sent);
        Assert.Equal(Dlq, record.QueueUrl);
        Assert.Equal(body, record.MessageBody);
        Assert.DoesNotContain("dead_letter", record.MessageBody, StringComparison.Ordinal);
        mock.Verify(c => c.DeleteMessageAsync(It.Is<DeleteMessageRequest>(r => r.ReceiptHandle == "rh-1"), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task VersionGatedMessageUnderDeleteStrategyIsDeletedWithoutARecord()
    {
        var (mock, sent) = MockWithDlq(WithSchemaVersion(Envelope(), "2"));
        var options = new SqsConsumerOptions { UnknownUrnStrategy = UnknownUrnStrategy.Delete, DeadLetterQueueUrl = Dlq };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Empty(sent);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task VersionGatedMessageWithoutADlqIsLeftToTheNativeMechanism()
    {
        var (mock, sent) = MockWithDlq(WithSchemaVersion(Envelope(), "2"));
        Exception? reported = null;
        var options = new SqsConsumerOptions { OnError = (e, _, _) => reported = e };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Empty(sent);
        Assert.NotNull(reported);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
        mock.Verify(c => c.ChangeMessageVisibilityAsync(It.IsAny<ChangeMessageVisibilityRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task VersionGatedMessageWhoseDlqWriteFailsIsNotDeletedAndIsReported()
    {
        var (mock, _) = MockWithDlq(WithSchemaVersion(Envelope(), "2"), new AmazonSQSException("dlq down"));
        var reported = new List<Exception>();
        var options = new SqsConsumerOptions { DeadLetterQueueUrl = Dlq, OnError = (e, _, _) => reported.Add(e) };

        var processed = await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Equal(1, processed);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
        Assert.Contains(reported, e => e is AmazonSQSException);
        Assert.Contains(reported, e => e.Message.Contains("bq-schema-version", StringComparison.Ordinal));
    }

    // ADR-0037 "Configured strategy only": the OnUnknownUrn hook (and the precedence it has over the strategy for an unknown
    // URN) must never change how a version-gated message is settled. Conformance runners configure no hook, so these
    // unit tests are the only cover for it.

    [Fact]
    public async Task HookOnlyConsumerSettlesAVersionGatedMessageAsFailAndWritesItRawWithTheDlqOn()
    {
        var hookCalls = 0;
        var body = Envelope();
        var (mock, sent) = MockWithDlq(WithSchemaVersion(body, "2"));
        var options = new SqsConsumerOptions
        {
            DeadLetterQueueUrl = Dlq,
            OnUnknownUrn = (_, _, _) => { hookCalls++; return Task.CompletedTask; },
        };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Equal(0, hookCalls);
        Assert.Equal(body, Assert.Single(sent).MessageBody);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task HookOnlyConsumerLeavesAVersionGatedMessageToTheNativeMechanismWithTheDlqOff()
    {
        // The hook would otherwise imply `delete` (it takes precedence for an unknown URN): the gate must not drop it.
        var hookCalls = 0;
        var (mock, sent) = MockWithDlq(WithSchemaVersion(Envelope(), "2"));
        var options = new SqsConsumerOptions { OnUnknownUrn = (_, _, _) => { hookCalls++; return Task.CompletedTask; } };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Equal(0, hookCalls);
        Assert.Empty(sent);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task HookWithTheDeadLetterStrategyWritesAVersionGatedMessageRawWithTheDlqOn()
    {
        var hookCalls = 0;
        var body = Envelope();
        var (mock, sent) = MockWithDlq(WithSchemaVersion(body, "2"));
        var options = new SqsConsumerOptions
        {
            UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter,
            DeadLetterQueueUrl = Dlq,
            OnUnknownUrn = (_, _, _) => { hookCalls++; return Task.CompletedTask; },
        };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Equal(0, hookCalls);
        Assert.Equal(body, Assert.Single(sent).MessageBody);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task HookWithTheDeadLetterStrategyLeavesAVersionGatedMessageToTheNativeMechanismWithTheDlqOff()
    {
        var hookCalls = 0;
        var (mock, sent) = MockWithDlq(WithSchemaVersion(Envelope(), "2"));
        var options = new SqsConsumerOptions
        {
            UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter,
            OnUnknownUrn = (_, _, _) => { hookCalls++; return Task.CompletedTask; },
        };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Equal(0, hookCalls);
        Assert.Empty(sent);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task TheHookStillAppliesToAnUnknownUrn()
    {
        // The unknown-URN path is unchanged: the hook runs, then the message is deleted.
        var hookCalls = 0;
        var (mock, sent) = MockWithDlq(Seed(Envelope(), 1));
        var options = new SqsConsumerOptions
        {
            DeadLetterQueueUrl = Dlq,
            OnUnknownUrn = (_, _, _) => { hookCalls++; return Task.CompletedTask; },
        };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Equal(1, hookCalls);
        Assert.Empty(sent);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task PoisonBodyIsWrittenAsAnAdr0035RecordToTheDlqThenDeleted()
    {
        var (mock, sent) = MockWithDlq(Seed("{\"not\":\"an envelope\"}", 3));
        var calls = 0;
        Exception? reported = null;
        var options = new SqsConsumerOptions { DeadLetterQueueUrl = Dlq, OnError = (e, _, _) => reported = e };

        await new SqsConsumer(mock.Object, Url, CountingHandler(() => calls++), options).PollAsync();

        Assert.Equal(0, calls);
        Assert.NotNull(reported);
        var record = Assert.Single(sent);
        Assert.Equal(Dlq, record.QueueUrl);
        using var doc = System.Text.Json.JsonDocument.Parse(record.MessageBody);
        Assert.Equal("an envelope", doc.RootElement.GetProperty("not").GetString());
        var block = doc.RootElement.GetProperty("dead_letter");
        Assert.Equal("poison", block.GetProperty("reason").GetString());
        Assert.Equal("orders", block.GetProperty("original_queue").GetString());
        Assert.Equal(2, block.GetProperty("attempts").GetInt32());
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
        mock.Verify(c => c.ChangeMessageVisibilityAsync(It.IsAny<ChangeMessageVisibilityRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    // ADR-0045 decision 1: a lone surrogate escape ANYWHERE in the body is poison. The first four positions are ones
    // EnvelopeCodec.Decode reads (it throws); the rest it does not (unknown/forbidden member, urn next to a job): the core BodyVerdict catches them.
    public static readonly string[] LoneSurrogateBodies =
    {
        "{\"job\":\"urn:babel:orders:created\",\"data\":{\"v\":\"\\ud800\"},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1}}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{\"\\ud800\":1},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1}}",
        "{\"job\":\"urn:babel:orders:created\\udc00\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1}}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t\\ud800x\",\"meta\":{\"id\":\"m1\",\"schema_version\":1}}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"x\":\"\\ud800\"}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"\\ud800\":1}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"x\":[{\"k\":\"\\udc00\"}]}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1,\"x\":\"\\ud800\"}}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"timestamp\":\"\\ud800\"}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"urn\":\"\\ud800\"}",
    };

    public static IEnumerable<object[]> LoneSurrogateCases() => LoneSurrogateBodies.Select(b => new object[] { b });

    // ADR-0045: a lone UTF-16 surrogate escape in any string or member name is poison. System.Text.Json cannot materialise it,
    // so Decode used to throw out of PollAsync and leave the message unsettled.
    [Theory]
    [MemberData(nameof(LoneSurrogateCases))]
    public async Task LoneSurrogateBodyIsPoisonNeverReachesTheHandlerAndIsWrappedUnchangedThenDeleted(string body)
    {
        var (mock, sent) = MockWithDlq(Seed(body, 1));
        var calls = 0;
        Exception? reported = null;
        var options = new SqsConsumerOptions { DeadLetterQueueUrl = Dlq, OnError = (e, _, _) => reported = e };

        var processed = await new SqsConsumer(mock.Object, Url, CountingHandler(() => calls++), options).PollAsync();

        Assert.Equal(1, processed);
        Assert.Equal(0, calls);
        Assert.NotNull(reported);
        Assert.DoesNotContain("..", reported!.Message, StringComparison.Ordinal);
        using var doc = System.Text.Json.JsonDocument.Parse(Assert.Single(sent).MessageBody);
        Assert.Equal(body, doc.RootElement.GetProperty("raw").GetString());
        Assert.False(doc.RootElement.TryGetProperty("raw_encoding", out _));
        Assert.Equal("poison", doc.RootElement.GetProperty("dead_letter").GetProperty("reason").GetString());
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
        mock.Verify(c => c.ChangeMessageVisibilityAsync(It.IsAny<ChangeMessageVisibilityRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    // Behaviour change (MINOR): the core BodyVerdict (the contract's identity_verdict rules, conformance) also rejects a known member of the
    // wrong JSON type. These bodies decode and pass Accepts, so they used to reach the handler; the contract calls them poison.
    public static readonly string[] ContractPoisonBodies =
    {
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"attempts\":\"1\"}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"attempts\":1.0}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1,\"created_at\":\"2026-12-06T00:00:00Z\"}}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1,\"queue\":5}}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"dead_letter\":5}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"dead_letter\":{\"failed_at\":1.5}}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{\"n\":1e400},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1}}",
        "{\"job\":\"urn:babel:orders:created\",\"trace_id\":5,\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1}}",
    };

    public static IEnumerable<object[]> ContractPoisonCases() => ContractPoisonBodies.Select(b => new object[] { b });

    [Theory]
    [MemberData(nameof(ContractPoisonCases))]
    public async Task ABodyTheContractCallsPoisonIsPoisonEvenThoughTheCodecAcceptsIt(string body)
    {
        Assert.True(EnvelopeCodec.Accepts(EnvelopeCodec.Decode(body)), "premise: the codec accepts it, so only the body verdict can reject it");
        var (mock, sent) = MockWithDlq(Seed(body, 1));
        var calls = 0;
        Exception? reported = null;
        var options = new SqsConsumerOptions { DeadLetterQueueUrl = Dlq, OnError = (e, _, _) => reported = e };

        await new SqsConsumer(mock.Object, Url, CountingHandler(() => calls++), options).PollAsync();

        Assert.Equal(0, calls);
        Assert.NotNull(reported);
        Assert.DoesNotContain("..", reported!.Message, StringComparison.Ordinal);
        var record = Assert.Single(sent).MessageBody;
        using var doc = System.Text.Json.JsonDocument.Parse(record);
        if (body.Contains("\"dead_letter\"", StringComparison.Ordinal))
        {
            Assert.Equal(body, doc.RootElement.GetProperty("raw").GetString()); // // ADR-0035 section 1: a strict JSON object without a top-level dead_letter member is spliced byte for byte, any other body is wrapped
        }
        else
        {
            Assert.StartsWith(body[..^1] + ",\"dead_letter\":", record, StringComparison.Ordinal);
        }

        Assert.Equal("poison", doc.RootElement.GetProperty("dead_letter").GetProperty("reason").GetString());
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task LoneSurrogateBodyWithoutADlqIsLeftToTheNativeRedrivePolicyAndTheLoopSurvives()
    {
        var (mock, sent) = MockWithDlq(Seed("{\"job\":\"urn:babel:orders:created\",\"data\":{\"v\":\"\\ud800\"},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1}}", 1));
        var calls = 0;

        var processed = await new SqsConsumer(mock.Object, Url, CountingHandler(() => calls++)).PollAsync();

        Assert.Equal(1, processed);
        Assert.Equal(0, calls);
        Assert.Empty(sent);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
        mock.Verify(c => c.ChangeMessageVisibilityAsync(It.IsAny<ChangeMessageVisibilityRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task ValidSurrogatePairBodyIsNotPoison()
    {
        var mock = MockReceiving(Seed("{\"job\":\"urn:babel:orders:created\",\"data\":{\"v\":\"\\ud83d\\ude00\"},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1}}", 1));
        var calls = 0;

        await new SqsConsumer(mock.Object, Url, CountingHandler(() => calls++)).PollAsync();

        Assert.Equal(1, calls);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task NonJsonPoisonBodyIsWrappedAsRaw()
    {
        var (mock, sent) = MockWithDlq(Seed("plain text", 1));

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), new SqsConsumerOptions { DeadLetterQueueUrl = Dlq }).PollAsync();

        using var doc = System.Text.Json.JsonDocument.Parse(Assert.Single(sent).MessageBody);
        Assert.Equal("plain text", doc.RootElement.GetProperty("raw").GetString());
        Assert.False(doc.RootElement.TryGetProperty("raw_encoding", out _));
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    // ADR-0037 "Configured strategy only" for the poison route: the OnUnknownUrn hook (and the `delete` it would imply, or
    // its precedence over the strategy) must never drop a poison body silently.

    [Fact]
    public async Task HookOnlyConsumerWritesAPoisonRecordWithTheDlqOn()
    {
        var hookCalls = 0;
        var (mock, sent) = MockWithDlq(Seed("junk", 1));
        var options = new SqsConsumerOptions
        {
            DeadLetterQueueUrl = Dlq,
            OnUnknownUrn = (_, _, _) => { hookCalls++; return Task.CompletedTask; },
        };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Equal(0, hookCalls);
        using var doc = System.Text.Json.JsonDocument.Parse(Assert.Single(sent).MessageBody);
        Assert.Equal("poison", doc.RootElement.GetProperty("dead_letter").GetProperty("reason").GetString());
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task HookOnlyConsumerLeavesAPoisonBodyToTheNativeMechanismWithTheDlqOff()
    {
        var hookCalls = 0;
        var (mock, sent) = MockWithDlq(Seed("junk", 1));
        var options = new SqsConsumerOptions { OnUnknownUrn = (_, _, _) => { hookCalls++; return Task.CompletedTask; } };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Equal(0, hookCalls);
        Assert.Empty(sent);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task HookWithTheDeadLetterStrategyHandlesPoisonByTheDlqState()
    {
        var hookCalls = 0;
        foreach (var dlqOn in new[] { true, false })
        {
            var (mock, sent) = MockWithDlq(Seed("junk", 1));
            var options = new SqsConsumerOptions
            {
                UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter,
                DeadLetterQueueUrl = dlqOn ? Dlq : null,
                OnUnknownUrn = (_, _, _) => { hookCalls++; return Task.CompletedTask; },
            };

            await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

            Assert.Equal(dlqOn ? 1 : 0, sent.Count);
            mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), dlqOn ? Times.Once() : Times.Never());
        }

        Assert.Equal(0, hookCalls);
    }

    [Fact]
    public async Task PoisonBodyToAFifoDlqGetsGroupAndDeduplicationIds()
    {
        var message = Seed("junk", 1);
        message.MessageId = "sqs-msg-1";
        var (mock, sent) = MockWithDlq(message);
        var options = new SqsConsumerOptions { DeadLetterQueueUrl = Url + ".dlq.fifo" };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        var record = Assert.Single(sent);
        Assert.Equal("orders", record.MessageGroupId);
        Assert.Equal("sqs-msg-1", record.MessageDeduplicationId);
    }

    [Fact]
    public async Task PoisonBodyUnderDeleteStrategyIsDeletedWithoutARecord()
    {
        var (mock, sent) = MockWithDlq(Seed("junk", 1));
        var options = new SqsConsumerOptions { UnknownUrnStrategy = UnknownUrnStrategy.Delete, DeadLetterQueueUrl = Dlq };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Empty(sent);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task PoisonBodyWithoutADlqIsLeftToTheNativeRedrivePolicy()
    {
        var (mock, sent) = MockWithDlq(Seed("junk", 1));

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>()).PollAsync();

        Assert.Empty(sent);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
        mock.Verify(c => c.ChangeMessageVisibilityAsync(It.IsAny<ChangeMessageVisibilityRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task PoisonBodyWhoseDlqWriteFailsIsNotDeleted()
    {
        var (mock, _) = MockWithDlq(Seed("junk", 1), new AmazonSQSException("dlq down"));
        var reported = new List<Exception>();
        var options = new SqsConsumerOptions { DeadLetterQueueUrl = Dlq, OnError = (e, _, _) => reported.Add(e) };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
        Assert.Contains(reported, e => e is AmazonSQSException);
    }

    [Fact]
    public async Task UnknownUrnCallsHandlerThenDeletesOrReportsOnError()
    {
        var withHook = MockReceiving(Seed(Envelope(), 1));
        string? unknown = null;
        var optionsA = new SqsConsumerOptions { OnUnknownUrn = (env, _, _) => { unknown = EnvelopeCodec.Urn(env); return Task.CompletedTask; } };
        await new SqsConsumer(withHook.Object, Url, new Dictionary<string, BabelHandler>(), optionsA).PollAsync();
        Assert.Equal("urn:babel:orders:created", unknown);
        withHook.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);

        var noHook = MockReceiving(Seed(Envelope(), 1));
        Exception? captured = null;
        var optionsB = new SqsConsumerOptions { OnError = (e, _, _) => captured = e };
        await new SqsConsumer(noHook.Object, Url, new Dictionary<string, BabelHandler>(), optionsB).PollAsync();
        Assert.IsType<UnknownUrnException>(captured);
        noHook.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task PollPassesContractReceiveOptions()
    {
        ReceiveMessageRequest? captured = null;
        var mock = new Mock<IAmazonSQS>();
        mock.Setup(c => c.ReceiveMessageAsync(It.IsAny<ReceiveMessageRequest>(), It.IsAny<CancellationToken>()))
            .Callback<ReceiveMessageRequest, CancellationToken>((req, _) => captured = req)
            .ReturnsAsync(new ReceiveMessageResponse { Messages = new List<Message>() });

        var options = new SqsConsumerOptions { WaitTimeSeconds = 5, VisibilityTimeout = 45, MaxMessages = 3 };
        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Equal(5, captured!.WaitTimeSeconds);
        Assert.Equal(45, captured.VisibilityTimeout);
        Assert.Equal(3, captured.MaxNumberOfMessages);
        Assert.Equal(new List<string> { "All" }, captured.MessageAttributeNames);
        Assert.Equal(new List<string> { "ApproximateReceiveCount" }, captured.MessageSystemAttributeNames);
    }

    [Fact]
    public async Task RunStopsWhenCancelled()
    {
        var mock = MockReceiving(null);
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>()).RunAsync(cts.Token);

        mock.Verify(c => c.ReceiveMessageAsync(It.IsAny<ReceiveMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task EmptyPollReturnsZero()
    {
        var mock = MockReceiving(null);
        var processed = await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>()).PollAsync();
        Assert.Equal(0, processed);
    }

    private static Message SeedWith(string body, string receiptHandle) => new()
    {
        Body = body,
        ReceiptHandle = receiptHandle,
        Attributes = new Dictionary<string, string> { ["ApproximateReceiveCount"] = "1" },
    };

    [Fact]
    public async Task FailingReleaseIsReportedAndTheBatchContinues()
    {
        var mock = new Mock<IAmazonSQS>();
        mock.Setup(c => c.ReceiveMessageAsync(It.IsAny<ReceiveMessageRequest>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new ReceiveMessageResponse
            {
                Messages = new List<Message> { SeedWith(Envelope(), "rh-bad"), SeedWith(Envelope(), "rh-good") },
            });
        mock.Setup(c => c.ChangeMessageVisibilityAsync(It.IsAny<ChangeMessageVisibilityRequest>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new ReceiptHandleIsInvalidException("expired"));
        mock.Setup(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new DeleteMessageResponse());
        var errors = new List<Exception>();
        var calls = 0;
        var handlers = new Dictionary<string, BabelHandler>
        {
            ["urn:babel:orders:created"] = (_, _, _) => ++calls == 1
                ? throw new InvalidOperationException("boom")
                : Task.CompletedTask,
        };
        var options = new SqsConsumerOptions { OnError = (e, _, _) => errors.Add(e) };

        var processed = await new SqsConsumer(mock.Object, Url, handlers, options).PollAsync();

        Assert.Equal(2, processed);
        Assert.Equal(2, calls);
        Assert.IsType<InvalidOperationException>(errors[0]);
        Assert.IsType<ReceiptHandleIsInvalidException>(errors[1]);
        mock.Verify(c => c.DeleteMessageAsync(It.Is<DeleteMessageRequest>(r => r.ReceiptHandle == "rh-good"), It.IsAny<CancellationToken>()), Times.Once);
        mock.Verify(c => c.DeleteMessageAsync(It.Is<DeleteMessageRequest>(r => r.ReceiptHandle == "rh-bad"), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task FailingUnknownUrnReleaseIsReported()
    {
        var mock = MockReceiving(Seed(Envelope(), 1));
        mock.Setup(c => c.ChangeMessageVisibilityAsync(It.IsAny<ChangeMessageVisibilityRequest>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new AmazonSQSException("throttled"));
        Exception? captured = null;
        var options = new SqsConsumerOptions
        {
            UnknownUrnStrategy = UnknownUrnStrategy.Release,
            OnError = (e, _, _) => captured = e,
        };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.IsType<AmazonSQSException>(captured);
    }

    [Fact]
    public async Task FailingDeadLetterSendIsReportedAndMessageNotDeleted()
    {
        var mock = MockReceiving(Seed(Envelope(), 1));
        mock.Setup(c => c.SendMessageAsync(It.IsAny<SendMessageRequest>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new AmazonSQSException("MissingParameter"));
        Exception? captured = null;
        var options = new SqsConsumerOptions
        {
            UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter,
            DeadLetterQueueUrl = Url + ".dlq",
            OnError = (e, _, _) => captured = e,
        };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.IsType<AmazonSQSException>(captured);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task ThrowingHandlerOnShutdownSkipsRelease()
    {
        var mock = MockReceiving(Seed(Envelope(), 1));
        using var cts = new CancellationTokenSource();
        var handlers = new Dictionary<string, BabelHandler>
        {
            ["urn:babel:orders:created"] = async (_, _, ct) =>
            {
                await cts.CancelAsync();
                ct.ThrowIfCancellationRequested();
            },
        };

        await new SqsConsumer(mock.Object, Url, handlers).PollAsync(cts.Token);

        mock.Verify(c => c.ChangeMessageVisibilityAsync(It.IsAny<ChangeMessageVisibilityRequest>(), It.IsAny<CancellationToken>()), Times.Never);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task FifoDeadLetterQueueGetsGroupAndDeduplicationIds()
    {
        const string dlq = Url + ".dlq.fifo";
        var mock = MockReceiving(Seed(Envelope(), 1));
        SendMessageRequest? sent = null;
        mock.Setup(c => c.SendMessageAsync(It.IsAny<SendMessageRequest>(), It.IsAny<CancellationToken>()))
            .Callback<SendMessageRequest, CancellationToken>((r, _) => sent = r)
            .ReturnsAsync(new SendMessageResponse());
        var options = new SqsConsumerOptions { UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter, DeadLetterQueueUrl = dlq };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.NotNull(sent);
        Assert.Equal("orders", sent!.MessageGroupId);
        Assert.False(string.IsNullOrEmpty(sent.MessageDeduplicationId));
        Assert.Equal(EnvelopeCodec.Decode(sent.MessageBody).Meta!.Id, sent.MessageDeduplicationId);
    }

    [Fact]
    public async Task StandardDeadLetterQueueHasNoGroupId()
    {
        var mock = MockReceiving(Seed(Envelope(), 1));
        SendMessageRequest? sent = null;
        mock.Setup(c => c.SendMessageAsync(It.IsAny<SendMessageRequest>(), It.IsAny<CancellationToken>()))
            .Callback<SendMessageRequest, CancellationToken>((r, _) => sent = r)
            .ReturnsAsync(new SendMessageResponse());
        var options = new SqsConsumerOptions { UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter, DeadLetterQueueUrl = Url + ".dlq" };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Null(sent!.MessageGroupId);
        Assert.Null(sent.MessageDeduplicationId);
    }

    [Fact]
    public async Task FailingDeleteAfterSuccessfulHandlerIsReportedDistinctlyAndNotReleased()
    {
        var mock = MockReceiving(Seed(Envelope(), 1));
        var throttled = new AmazonSQSException("RequestThrottled");
        mock.Setup(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(throttled);
        var errors = new List<Exception>();
        var calls = 0;
        var handlers = new Dictionary<string, BabelHandler>
        {
            ["urn:babel:orders:created"] = (_, _, _) => { calls++; return Task.CompletedTask; },
        };
        var options = new SqsConsumerOptions { OnError = (e, _, _) => errors.Add(e) };

        var processed = await new SqsConsumer(mock.Object, Url, handlers, options).PollAsync();

        Assert.Equal(1, processed);
        Assert.Equal(1, calls);
        var error = Assert.Single(errors);
        Assert.IsType<BabelQueueException>(error);
        Assert.Same(throttled, error.InnerException);
        mock.Verify(c => c.ChangeMessageVisibilityAsync(It.IsAny<ChangeMessageVisibilityRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task StrategyIsSnapshottedAtConstruction()
    {
        var mock = MockReceiving(Seed(Envelope(), 1));
        Exception? captured = null;
        var options = new SqsConsumerOptions { OnError = (e, _, _) => captured = e };
        var consumer = new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options);

        options.UnknownUrnStrategy = UnknownUrnStrategy.Delete;
        await consumer.PollAsync();

        Assert.IsType<UnknownUrnException>(captured);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Theory]
    [InlineData("dead-letter")]
    [InlineData("")]
    [InlineData("FAIL")]
    public void UnrecognisedUnknownUrnStrategyIsRejected(string strategy)
    {
        var options = new SqsConsumerOptions { UnknownUrnStrategy = strategy };

        Assert.Throws<ArgumentException>(
            () => new SqsConsumer(new Mock<IAmazonSQS>().Object, Url, new Dictionary<string, BabelHandler>(), options));
    }

    // ---- ADR-0039 section 5.1: dead-letter observer ----

    private sealed class RecordingObserver : IDeadLetterObserver
    {
        public List<DeadLetterEvent> Events { get; } = new();

        public bool Throw { get; init; }

        public void OnDeadLetter(DeadLetterEvent deadLetterEvent)
        {
            Events.Add(deadLetterEvent);
            if (Throw)
            {
                throw new InvalidOperationException("observer failure");
            }
        }
    }

    [Fact]
    public async Task ObserverIsCalledOnceForAVersionGatedRawBodyWithAnEmptyReason()
    {
        var observer = new RecordingObserver();
        var (mock, _) = MockWithDlq(WithSchemaVersion(Envelope(), "2"));
        var options = new SqsConsumerOptions { DeadLetterQueueUrl = Dlq, DeadLetterObserver = observer };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Equal(new DeadLetterEvent("orders", "orders.dlq", string.Empty), Assert.Single(observer.Events));
    }

    [Fact]
    public async Task ObserverIsCalledOnceForAPoisonBodyWithTheCanonicalReason()
    {
        var observer = new RecordingObserver();
        var (mock, _) = MockWithDlq(Seed("{\"not\":\"an envelope\"}", 1));
        var options = new SqsConsumerOptions { DeadLetterQueueUrl = Dlq, DeadLetterObserver = observer };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Equal(new DeadLetterEvent("orders", "orders.dlq", "poison"), Assert.Single(observer.Events));
    }

    [Fact]
    public async Task ObserverIsCalledOnceForAnUnknownUrnDeadLetterWithTheEnvelopeQueue()
    {
        var observer = new RecordingObserver();
        var (mock, _) = MockWithDlq(Seed(Envelope(), 1));
        var options = new SqsConsumerOptions
        {
            UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter,
            DeadLetterQueueUrl = Dlq,
            DeadLetterObserver = observer,
        };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Equal(new DeadLetterEvent("orders", "orders.dlq", "unknown_urn"), Assert.Single(observer.Events));
    }

    private static string EnvelopeFor(string queue)
        => Envelope().Replace("\"queue\":\"orders\"", "\"queue\":\"" + queue + "\"", StringComparison.Ordinal);

    [Fact]
    public async Task UnknownUrnEventCarriesTheEnvelopeQueueNotTheConsumerQueue()
    {
        var body = EnvelopeFor("billing");
        Assert.Contains("\"queue\":\"billing\"", body, StringComparison.Ordinal);
        var observer = new RecordingObserver();
        var (mock, _) = MockWithDlq(Seed(body, 1));
        var options = new SqsConsumerOptions
        {
            UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter,
            DeadLetterQueueUrl = Dlq,
            DeadLetterObserver = observer,
        };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Equal(new DeadLetterEvent("billing", "orders.dlq", "unknown_urn"), Assert.Single(observer.Events));
    }

    [Theory]
    [InlineData("")]
    [InlineData("  ")]
    [InlineData("\\t\\n")]
    public async Task UnknownUrnEventFallsBackToTheConsumerQueueWhenMetaQueueIsBlank(string blank)
    {
        var body = EnvelopeFor(blank);
        var observer = new RecordingObserver();
        var (mock, _) = MockWithDlq(Seed(body, 1));
        var options = new SqsConsumerOptions
        {
            UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter,
            DeadLetterQueueUrl = Dlq,
            DeadLetterObserver = observer,
        };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Equal("orders", Assert.Single(observer.Events).Queue);
    }

    [Fact]
    public async Task PoisonAndGatedEventsCarryTheConsumerQueueEvenWhenTheBodyNamesAnother()
    {
        var observer = new RecordingObserver();
        var options = new SqsConsumerOptions { DeadLetterQueueUrl = Dlq, DeadLetterObserver = observer };

        // Poison: carries meta.queue "billing" but has no job/urn identity.
        var (poison, _) = MockWithDlq(Seed("{\"meta\":{\"queue\":\"billing\"}}", 1));
        await new SqsConsumer(poison.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        // Version-gated: a valid envelope for "billing" behind an unsupported bq-schema-version attribute.
        var (gated, _) = MockWithDlq(WithSchemaVersion(EnvelopeFor("billing"), "2"));
        await new SqsConsumer(gated.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Equal(
            new[] { new DeadLetterEvent("orders", "orders.dlq", "poison"), new DeadLetterEvent("orders", "orders.dlq", string.Empty) },
            observer.Events);
    }

    [Fact]
    public async Task ObserverIsNotCalledWhenTheDlqWriteFails()
    {
        foreach (var message in new[] { WithSchemaVersion(Envelope(), "2"), Seed("{\"not\":\"an envelope\"}", 1), Seed(Envelope(), 1) })
        {
            var observer = new RecordingObserver();
            var (mock, _) = MockWithDlq(message, new AmazonSQSException("dlq down"));
            var options = new SqsConsumerOptions
            {
                UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter,
                DeadLetterQueueUrl = Dlq,
                DeadLetterObserver = observer,
                OnError = (_, _, _) => { },
            };

            await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

            Assert.Empty(observer.Events);
            mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
        }
    }

    [Fact]
    public async Task ObserverIsNotCalledWhenNothingIsWrittenToTheDlq()
    {
        var observer = new RecordingObserver();

        // No DLQ URL: poison and gated are left to the native RedrivePolicy; the dead_letter strategy degrades to delete.
        foreach (var message in new[] { WithSchemaVersion(Envelope(), "2"), Seed("{\"not\":\"an envelope\"}", 1), Seed(Envelope(), 1) })
        {
            var (mock, sent) = MockWithDlq(message);
            var options = new SqsConsumerOptions { UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter, DeadLetterObserver = observer };
            await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();
            Assert.Empty(sent);
        }

        // Delete strategy with a DLQ configured: dropped, not dead-lettered.
        foreach (var message in new[] { WithSchemaVersion(Envelope(), "2"), Seed("{\"not\":\"an envelope\"}", 1) })
        {
            var (mock, sent) = MockWithDlq(message);
            var options = new SqsConsumerOptions
            {
                UnknownUrnStrategy = UnknownUrnStrategy.Delete,
                DeadLetterQueueUrl = Dlq,
                DeadLetterObserver = observer,
            };
            await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();
            Assert.Empty(sent);
        }

        Assert.Empty(observer.Events);
    }

    [Fact]
    public async Task ThrowingObserverDoesNotChangeTheSettleOutcome()
    {
        var observer = new RecordingObserver { Throw = true };
        var (mock, sent) = MockWithDlq(Seed("{\"not\":\"an envelope\"}", 1));
        var reported = new List<Exception>();
        var options = new SqsConsumerOptions
        {
            DeadLetterQueueUrl = Dlq,
            DeadLetterObserver = observer,
            OnError = (e, _, _) => reported.Add(e),
        };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Single(observer.Events);
        Assert.Single(sent);
        mock.Verify(c => c.DeleteMessageAsync(It.Is<DeleteMessageRequest>(r => r.ReceiptHandle == "rh-1"), It.IsAny<CancellationToken>()), Times.Once);
        Assert.IsType<BabelQueueException>(Assert.Single(reported));
    }

    [Fact]
    public async Task ThrowingObserverOnAnUnknownUrnDeadLetterStillDeletesTheMessage()
    {
        var observer = new RecordingObserver { Throw = true };
        var (mock, sent) = MockWithDlq(Seed(Envelope(), 1));
        var errors = 0;
        var options = new SqsConsumerOptions
        {
            UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter,
            DeadLetterQueueUrl = Dlq,
            DeadLetterObserver = observer,
            OnError = (_, _, _) => errors++,
        };

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), options).PollAsync();

        Assert.Single(sent);
        Assert.Equal(0, errors);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
    }
}
