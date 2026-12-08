using System.Diagnostics;
using Amazon.SQS;
using Amazon.SQS.Model;
using BabelQueue;
using BabelQueue.Sqs;
using Moq;
using Xunit;

namespace BabelQueue.Sqs.Tests;

/// <summary>
/// ADR-0044: the one message the SQS consumer deletes without handling and keeps nowhere — an unknown URN under
/// <c>dead_letter</c> with no DLQ URL — is a logged terminal drop (<c>reason=dead_letter_disabled</c>), never a write.
/// What SQS owns (redrive, visibility, the native hand-off) is not a terminal drop and stays unchanged.
/// </summary>
public sealed class TerminalDropTests
{
    private const string Url = "https://sqs.eu-central-1.amazonaws.com/123456789012/orders";
    private const string DlqUrl = "https://sqs.eu-central-1.amazonaws.com/123456789012/orders-dlq";
    private const string Urn = "urn:babel:orders:created";
    private const string DropMarker = "terminal drop";

    /// <summary>Captures <see cref="Trace"/> warnings that carry <paramref name="filter"/> (other tests trace in parallel).</summary>
    private sealed class TraceCapture : TraceListener
    {
        private readonly string _filter;
        private readonly object _gate = new();
        private readonly List<string> _messages = new();

        public TraceCapture(string filter)
        {
            _filter = filter;
            Trace.Listeners.Add(this);
        }

        public IReadOnlyList<string> Messages
        {
            get { lock (_gate) { return _messages.ToList(); } }
        }

        public override void Write(string? message) => WriteLine(message);

        public override void WriteLine(string? message)
        {
            if (message is not null && message.Contains(_filter, StringComparison.Ordinal) && message.Contains(DropMarker, StringComparison.Ordinal))
            {
                lock (_gate) { _messages.Add(message); }
            }
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                Trace.Listeners.Remove(this);
            }

            base.Dispose(disposing);
        }
    }

    /// <summary>Throws for the records of one test only (<paramref name="filter"/>), so parallel tests are not disturbed.</summary>
    private sealed class ThrowingListener : TraceListener
    {
        private readonly string _filter;

        public ThrowingListener(string filter)
        {
            _filter = filter;
            Trace.Listeners.Add(this);
        }

        public override void Write(string? message)
        {
        }

        public override void WriteLine(string? message)
        {
            if (message is not null && message.Contains(_filter, StringComparison.Ordinal) && message.Contains(DropMarker, StringComparison.Ordinal))
            {
                throw new InvalidOperationException("listener");
            }
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                Trace.Listeners.Remove(this);
            }

            base.Dispose(disposing);
        }
    }

    private static Mock<IAmazonSQS> MockReceiving(Message message)
    {
        var mock = new Mock<IAmazonSQS>();
        mock.Setup(c => c.ReceiveMessageAsync(It.IsAny<ReceiveMessageRequest>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new ReceiveMessageResponse { Messages = new List<Message> { message } });
        mock.Setup(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new DeleteMessageResponse());
        mock.Setup(c => c.SendMessageAsync(It.IsAny<SendMessageRequest>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new SendMessageResponse());
        mock.Setup(c => c.ChangeMessageVisibilityAsync(It.IsAny<ChangeMessageVisibilityRequest>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new ChangeMessageVisibilityResponse());
        return mock;
    }

    private static Message Seed(string body, int receiveCount) => new()
    {
        Body = body,
        ReceiptHandle = "rh-1",
        Attributes = new Dictionary<string, string> { ["ApproximateReceiveCount"] = receiveCount.ToString(System.Globalization.CultureInfo.InvariantCulture) },
    };

    private static Envelope Envelope() =>
        EnvelopeCodec.Make(Urn, new Dictionary<string, object?> { ["order_id"] = 7 }, "orders", "trace-drop");

    [Fact]
    public async Task DeadLetterStrategyWithNoDlqUrlDeletesNeverWritesAndLogsOnce()
    {
        var env = Envelope();
        var mock = MockReceiving(Seed(EnvelopeCodec.Encode(env), 3)); // 3rd delivery -> attempts 2
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), new SqsConsumerOptions
        {
            UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter,
        }).PollAsync();

        mock.Verify(c => c.SendMessageAsync(It.IsAny<SendMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
        mock.Verify(c => c.DeleteMessageAsync(It.Is<DeleteMessageRequest>(r => r.ReceiptHandle == "rh-1"), It.IsAny<CancellationToken>()), Times.Once);
        var record = Assert.Single(capture.Messages);
        Assert.Contains("reason=dead_letter_disabled", record, StringComparison.Ordinal);
        Assert.Contains($"meta_id={env.Meta!.Id} ", record, StringComparison.Ordinal);
        Assert.Contains("trace_id=trace-drop ", record, StringComparison.Ordinal);
        Assert.Contains("queue=orders ", record, StringComparison.Ordinal);
        Assert.EndsWith("attempts=2", record, StringComparison.Ordinal);
    }

    [Fact]
    public async Task DeadLetterStrategyWithADlqUrlWritesAndDoesNotLog()
    {
        var env = Envelope();
        var mock = MockReceiving(Seed(EnvelopeCodec.Encode(env), 1));
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), new SqsConsumerOptions
        {
            UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter,
            DeadLetterQueueUrl = DlqUrl,
        }).PollAsync();

        mock.Verify(c => c.SendMessageAsync(It.Is<SendMessageRequest>(r => r.QueueUrl == DlqUrl), It.IsAny<CancellationToken>()), Times.Once);
        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
        Assert.Empty(capture.Messages);
    }

    [Fact]
    public async Task ExplicitDeleteDoesNotLog()
    {
        var env = Envelope();
        var mock = MockReceiving(Seed(EnvelopeCodec.Encode(env), 1));
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), new SqsConsumerOptions
        {
            UnknownUrnStrategy = UnknownUrnStrategy.Delete,
        }).PollAsync();

        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
        Assert.Empty(capture.Messages);
    }

    [Fact]
    public async Task FailUnknownUrnIsLeftToSqsNotDeletedAndNotLoggedAsADrop()
    {
        var env = Envelope();
        var mock = MockReceiving(Seed(EnvelopeCodec.Encode(env), 9));
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>()).PollAsync();

        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
        Assert.Empty(capture.Messages);
    }

    [Fact]
    public async Task ExhaustedHandlerIsLeftToSqsNotDeletedAndNotLoggedAsADrop()
    {
        var env = Envelope();
        var mock = MockReceiving(Seed(EnvelopeCodec.Encode(env), 50));
        var handlers = new Dictionary<string, BabelHandler> { [Urn] = (_, _, _) => throw new InvalidOperationException("boom") };
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new SqsConsumer(mock.Object, Url, handlers).PollAsync();

        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
        mock.Verify(c => c.ChangeMessageVisibilityAsync(It.IsAny<ChangeMessageVisibilityRequest>(), It.IsAny<CancellationToken>()), Times.Once);
        Assert.Empty(capture.Messages);
    }

    [Fact]
    public async Task PoisonBodyWithNoDlqUnderDeadLetterStrategyStaysNativeAndWritesNothing()
    {
        const string body = "{\"job\":\"urn:babel:orders:created\",\"data\":7,\"trace_id\":\"t\",\"meta\":{\"id\":\"poison-meta-native\"}}";
        var mock = MockReceiving(Seed(body, 1));
        using var capture = new TraceCapture("poison-meta-native");

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), new SqsConsumerOptions
        {
            UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter,
        }).PollAsync();

        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
        mock.Verify(c => c.SendMessageAsync(It.IsAny<SendMessageRequest>(), It.IsAny<CancellationToken>()), Times.Never);
        Assert.Empty(capture.Messages);
    }

    [Fact]
    public async Task AThrowingTraceListenerNeverDisturbsTheDelete()
    {
        var env = Envelope();
        var mock = MockReceiving(Seed(EnvelopeCodec.Encode(env), 1));
        using var listener = new ThrowingListener(env.Meta!.Id!);

        await new SqsConsumer(mock.Object, Url, new Dictionary<string, BabelHandler>(), new SqsConsumerOptions
        {
            UnknownUrnStrategy = UnknownUrnStrategy.DeadLetter,
        }).PollAsync();

        mock.Verify(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), It.IsAny<CancellationToken>()), Times.Once);
    }
}
