import Foundation
import Logging
import Testing

@testable import MCP

/// The tests of the requests that a server sends to a client.
///
/// Each test holds a handler of the client on a gate that the test opens. No test
/// uses a clock. When the client does not read a message, the test waits until
/// the time limit of the suite cancels it. The time limit is the limit of
/// `ClientTests`. The cancel ends each wait of the test on an `AsyncStream` or
/// on a request of the server, so the test fails and does not hang.
@Suite("Client incoming request tests", .timeLimit(.minutes(1)))
struct ClientIncomingRequestTests {
    /// The roots that the roots handler of the client gives.
    static let roots = [Root(uri: "file:///workspace", name: "Workspace")]

    /// The outcome that a held handler records when a cancel ends its gate.
    static let cancelled = "cancelled"

    /// The outcome that a held handler records when the test opens its gate.
    static let opened = "opened"

    /// A server and a client that are connected in memory.
    struct Connection {
        /// The server.
        let server: Server
        /// The client.
        let client: Client
        /// The transport of the client, which keeps each message that the client sends.
        let clientTransport: RecordingTransport
    }

    /// Makes a server and a client, lets `register` add the handlers of the
    /// client, and connects the two.
    ///
    /// - Parameter register: The closure that adds the handlers to the client.
    /// - Returns: The connected server and client.
    static func connect(
        registering register: (Client) async -> Void
    ) async throws -> Connection {
        let (clientSide, serverSide) = await InMemoryTransport.createConnectedPair()
        let clientTransport = RecordingTransport(clientSide)
        let server = Server(name: "AskingServer", version: "1.0")
        let client = Client(
            name: "AnsweringClient", version: "1.0",
            capabilities: .init(elicitation: .init(), roots: .init()))
        await register(client)
        try await server.start(transport: serverSide)
        try await client.connect(transport: clientTransport)
        return Connection(server: server, client: client, clientTransport: clientTransport)
    }

    /// Asks the client a question that a held handler answers.
    ///
    /// - Parameter server: The server that asks.
    /// - Returns: The task that waits for the answer.
    static func ask(_ server: Server) -> Task<CreateElicitation.Result, Error> {
        Task {
            try await server.requestElicitation(message: "held?", requestedSchema: .init())
        }
    }

    @Test("A held handler does not stop the client from reading another request")
    func heldHandlerDoesNotStopReading() async throws {
        let (gate, openGate) = AsyncStream<Void>.makeStream()
        defer { openGate.finish() }
        let (entries, enter) = AsyncStream<Void>.makeStream()
        let connection = try await Self.connect { client in
            await client.withElicitationHandler { _ in
                enter.yield()
                for await _ in gate {}
                return .init(action: .decline)
            }
            await client.withRootsHandler { Self.roots }
        }
        let asking = Self.ask(connection.server)
        var entered = entries.makeAsyncIterator()
        try #require(await entered.next() != nil)

        // The gate is closed: the client answers this request while the
        // handler of the question waits.
        let roots = try await connection.server.listRoots()
        #expect(roots == Self.roots)

        openGate.finish()
        #expect(try await asking.value.action == .decline)
        await connection.client.disconnect()
        await connection.server.stop()
    }

    @Test("A cancel of the server ends a held handler, and the client does not answer it")
    func cancelEndsHeldHandler() async throws {
        let (gate, openGate) = AsyncStream<Void>.makeStream()
        defer { openGate.finish() }
        let (entries, enter) = AsyncStream<Void>.makeStream()
        let (outcomes, outcome) = AsyncStream<String>.makeStream()
        let connection = try await Self.connect { client in
            await client.withElicitationHandler { _ in
                enter.yield()
                for await _ in gate {}
                outcome.yield(Task.isCancelled ? Self.cancelled : Self.opened)
                try Task.checkCancellation()
                return .init(action: .decline)
            }
        }
        let asking = Self.ask(connection.server)
        var entered = entries.makeAsyncIterator()
        try #require(await entered.next() != nil)

        // The server sends `notifications/cancelled` for the question.
        asking.cancel()
        var outcomeIterator = outcomes.makeAsyncIterator()
        #expect(await outcomeIterator.next() == Self.cancelled)
        await #expect(throws: CancellationError.self) { try await asking.value }

        // The disconnect waits for the end of the handler task, so each
        // message that the task can send is now in the record.
        await connection.client.disconnect()
        #expect(await connection.clientTransport.sentResponseIDs.isEmpty)
        await connection.server.stop()
    }

    @Test("A disconnect cancels each held handler and returns after their end")
    func disconnectEndsHeldHandlers() async throws {
        let questionCount = 2
        let (entries, enter) = AsyncStream<Void>.makeStream()
        let (outcomes, outcome) = AsyncStream<String>.makeStream()
        let release = Gate()
        let events = EventLog()
        let connection = try await Self.connect { client in
            await client.withElicitationHandler { _ in
                enter.yield()
                // Each handler holds on its own stream, because two tasks
                // cannot wait on one `AsyncStream`. Only a cancel ends it.
                let (held, keep) = AsyncStream<Void>.makeStream()
                defer { keep.finish() }
                for await _ in held {}
                outcome.yield(Task.isCancelled ? Self.cancelled : Self.opened)
                await release.wait()
                await events.record("ended")
                return .init(action: .decline)
            }
        }
        let askings = (0..<questionCount).map { _ in Self.ask(connection.server) }
        var entered = entries.makeAsyncIterator()
        for _ in 0..<questionCount {
            try #require(await entered.next() != nil)
        }

        let disconnecting = Task {
            await connection.client.disconnect()
            await events.record("disconnected")
        }
        var outcomeIterator = outcomes.makeAsyncIterator()
        for _ in 0..<questionCount {
            #expect(await outcomeIterator.next() == Self.cancelled)
        }
        await events.record("released")
        await release.open()
        await disconnecting.value

        #expect(await events.entries == ["released", "ended", "ended", "disconnected"])
        await connection.server.stop()
        for asking in askings {
            await #expect(throws: (any Error).self) { try await asking.value }
        }
    }
}

/// A transport that sends through an in-memory transport and keeps each
/// message that it sends.
actor RecordingTransport: Transport {
    /// The logger of the in-memory transport.
    nonisolated let logger: Logger

    /// The in-memory transport that moves the messages.
    private let inner: InMemoryTransport

    /// The stream of the in-memory transport, which `connect()` gets.
    private var stream: AsyncThrowingStream<Data, Swift.Error>?

    /// The messages that this transport sent, in the order of the sends.
    private(set) var sent: [Data] = []

    /// Makes a transport that sends through `inner`.
    ///
    /// - Parameter inner: The in-memory transport that moves the messages.
    init(_ inner: InMemoryTransport) {
        self.inner = inner
        self.logger = inner.logger
    }

    /// The IDs of the JSON-RPC responses that this transport sent.
    var sentResponseIDs: [String] {
        sent.compactMap { data in
            guard let object = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
                object["method"] == nil
            else { return nil }
            return "\(object["id"] ?? "none")"
        }
    }

    /// Connects the in-memory transport and gets its stream.
    func connect() async throws {
        try await inner.connect()
        stream = await inner.receive()
    }

    /// Disconnects the in-memory transport.
    func disconnect() async {
        await inner.disconnect()
    }

    /// Keeps `data` and sends it through the in-memory transport.
    ///
    /// - Parameter data: The message to send.
    func send(_ data: Data) async throws {
        sent.append(data)
        try await inner.send(data)
    }

    /// Gives the stream of the in-memory transport, or an empty stream before `connect()`.
    func receive() -> AsyncThrowingStream<Data, Swift.Error> {
        stream ?? AsyncThrowingStream { $0.finish() }
    }
}

/// A gate that a cancel does not open. Only `open()` lets the waiters continue.
actor Gate {
    /// The tasks that wait for the gate to open.
    private var waiters: [CheckedContinuation<Void, Never>] = []

    /// Whether the gate is open.
    private var isOpen = false

    /// Waits until the gate is open.
    func wait() async {
        if isOpen { return }
        await withCheckedContinuation { waiters.append($0) }
    }

    /// Opens the gate and lets each waiter continue.
    func open() {
        isOpen = true
        for waiter in waiters {
            waiter.resume()
        }
        waiters = []
    }
}

/// A list of events in the order in which they occurred.
actor EventLog {
    /// The events, in the order in which they occurred.
    private(set) var entries: [String] = []

    /// Adds `event` to the end of the list.
    ///
    /// - Parameter event: The event to add.
    func record(_ event: String) {
        entries.append(event)
    }
}
