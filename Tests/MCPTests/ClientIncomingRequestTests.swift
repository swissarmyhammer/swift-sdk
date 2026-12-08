import Foundation
import Logging
import Testing

@testable import MCP

/// The tests of the requests that a server sends to a client.
///
/// Each test holds a handler of the client on a gate that the test opens. No test
/// uses a clock. When the client does not read a message, the test waits until
/// the time limit of the suite cancels it. The time limit is the limit of
/// `ClientTests`.
///
/// Each wait of a test body ends on that cancel, so the test fails and does not
/// hang: the test waits only on an `AsyncStream`, on a request of the server, on
/// a task through ``value(of:)``, which passes the cancel to the task, on a
/// `connect` through ``connect(_:transport:)``, which a cancel ends with a
/// disconnect, or on a handler that a gate holds after the test opened that
/// gate. A handler can wait on a ``Gate``, which a cancel does not open. That
/// wait is the purpose of the gate: it shows a handler that does not stop on a
/// cancel.
@Suite("Client incoming request tests", .timeLimit(.minutes(1)))
struct ClientIncomingRequestTests {
    /// The roots that the roots handler of the client gives.
    static let roots = [Root(uri: "file:///workspace", name: "Workspace")]

    /// The outcome that a held handler records when a cancel ends its gate.
    static let cancelled = "cancelled"

    /// The outcome that a held handler records when the test opens its gate.
    static let opened = "opened"

    /// The ID that the raw server gives to each of its requests.
    static let questionID: ID = "question"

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
        try await connect(client, transport: clientTransport)
        return Connection(server: server, client: client, clientTransport: clientTransport)
    }

    /// Connects a client to a raw server: a transport that the test reads and
    /// writes, with no `Server`. The raw server can send each request with the
    /// ID that the test gives.
    ///
    /// - Parameter register: The closure that adds the handlers to the client.
    /// - Returns: The connected raw server and client.
    static func connectToRawServer(
        registering register: (Client) async -> Void
    ) async throws -> RawServer {
        let client = Client(
            name: "AnsweringClient", version: "1.0", capabilities: .init(roots: .init()))
        await register(client)
        return try await connectToRawServer(client)
    }

    /// Connects `client` to a new raw server. A client that disconnected can
    /// connect again in this way.
    ///
    /// - Parameter client: The client to connect.
    /// - Returns: The connected raw server.
    static func connectToRawServer(_ client: Client) async throws -> RawServer {
        let (clientSide, serverSide) = await InMemoryTransport.createConnectedPair()
        try await serverSide.connect()
        let messages = await serverSide.receive()
        let connecting = Task { try await connect(client, transport: clientSide) }
        var iterator = messages.makeAsyncIterator()
        let initializeData = try #require(try await iterator.next())
        let initialize = try JSONDecoder().decode(Request<Initialize>.self, from: initializeData)
        let server = RawServer(client: client, transport: serverSide, messages: messages)
        try await server.send(
            Initialize.response(
                id: initialize.id,
                result: .init(
                    protocolVersion: Version.latest, capabilities: .init(),
                    serverInfo: .init(name: "RawServer", version: "1.0"), instructions: nil)))
        try await value(of: connecting)
        return server
    }

    /// Connects `client` through `transport`.
    ///
    /// `Client.connect` waits for the answer of the server, and a cancel does
    /// not end that wait. A disconnect ends it, so a cancel of the caller
    /// disconnects the client.
    ///
    /// - Parameters:
    ///   - client: The client to connect.
    ///   - transport: The transport of the client.
    static func connect(_ client: Client, transport: any Transport) async throws {
        _ = try await withTaskCancellationHandler {
            try await client.connect(transport: transport)
        } onCancel: {
            Task { await client.disconnect() }
        }
    }

    /// Waits until the task is cancelled.
    ///
    /// Each call has its own stream, because two tasks cannot wait on one
    /// `AsyncStream`. Only a cancel ends the wait.
    static func holdUntilCancelled() async {
        let (held, keep) = AsyncStream<Void>.makeStream()
        defer { keep.finish() }
        for await _ in held {}
    }

    /// Waits for the value of `task`. A cancel of the caller cancels `task`, so
    /// that a task that stops on a cancel ends the wait.
    ///
    /// - Parameter task: The task to wait for.
    /// - Returns: The value of the task.
    static func value<T: Sendable>(of task: Task<T, Error>) async throws -> T {
        try await withTaskCancellationHandler {
            try await task.value
        } onCancel: {
            task.cancel()
        }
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
        #expect(try await Self.value(of: asking).action == .decline)
        await connection.client.disconnect()
        await connection.server.stop()
    }

    @Test("A cancel of the server stops the response of a handler that ignores the cancel")
    func cancelStopsResponse() async throws {
        let release = Gate()
        let (entries, enter) = AsyncStream<Void>.makeStream()
        let (cancels, cancel) = AsyncStream<Void>.makeStream()
        let connection = try await Self.connect { client in
            await client.withElicitationHandler { _ in
                enter.yield()
                // The handler sees the cancel, but it does not stop: it gives a
                // good result after the test opens the gate.
                await withTaskCancellationHandler {
                    await release.wait()
                } onCancel: {
                    cancel.yield()
                }
                return .init(action: .decline)
            }
        }
        let asking = Self.ask(connection.server)
        var entered = entries.makeAsyncIterator()
        try #require(await entered.next() != nil)

        // The server sends `notifications/cancelled` for the question.
        asking.cancel()
        var cancelIterator = cancels.makeAsyncIterator()
        #expect(await cancelIterator.next() != nil)
        await #expect(throws: CancellationError.self) { try await Self.value(of: asking) }

        await release.open()
        await connection.client.waitForIncomingRequestTasks()
        #expect(await connection.clientTransport.sentResponseIDs.isEmpty)
        await connection.client.disconnect()
        await connection.server.stop()
    }

    @Test("A second request with the ID of a live request gets an error, and a cancel ends the first")
    func duplicateIDOfLiveRequest() async throws {
        let (entries, enter) = AsyncStream<Void>.makeStream()
        let (outcomes, outcome) = AsyncStream<String>.makeStream()
        let handlerEntries = Counter()
        let server = try await Self.connectToRawServer { client in
            await client.withRootsHandler {
                await handlerEntries.increment()
                enter.yield()
                await Self.holdUntilCancelled()
                outcome.yield(Task.isCancelled ? Self.cancelled : Self.opened)
                return Self.roots
            }
        }
        var messages = server.messages.makeAsyncIterator()
        try await server.send(ListRoots.request(id: Self.questionID))
        var entered = entries.makeAsyncIterator()
        try #require(await entered.next() != nil)

        try await server.send(ListRoots.request(id: Self.questionID))
        let duplicate = try #require(try await RawServer.nextResponse(&messages))
        #expect(duplicate.id == "\(Self.questionID)" && duplicate.isError)

        try await server.send(CancelledNotification.message(.init(requestId: Self.questionID)))
        var outcomeIterator = outcomes.makeAsyncIterator()
        #expect(await outcomeIterator.next() == Self.cancelled)
        await server.client.disconnect()
        #expect(await handlerEntries.count == 1)
    }

    @Test("The end of an old handler does not remove the entry of a new request with the same ID")
    func oldHandlerKeepsNewEntry() async throws {
        let release = Gate()
        let handlerEntries = Counter()
        let (entries, enter) = AsyncStream<Void>.makeStream()
        let (cancels, cancel) = AsyncStream<Void>.makeStream()
        let (outcomes, outcome) = AsyncStream<String>.makeStream()
        let oldServer = try await Self.connectToRawServer { client in
            await client.withRootsHandler {
                let isOld = await handlerEntries.increment() == 1
                enter.yield()
                if isOld {
                    // The old handler does not stop on the cancel of the disconnect.
                    await withTaskCancellationHandler {
                        await release.wait()
                    } onCancel: {
                        cancel.yield()
                    }
                } else {
                    await Self.holdUntilCancelled()
                    outcome.yield(Task.isCancelled ? Self.cancelled : Self.opened)
                }
                return Self.roots
            }
        }
        let client = oldServer.client
        try await oldServer.send(ListRoots.request(id: Self.questionID))
        var entered = entries.makeAsyncIterator()
        try #require(await entered.next() != nil)

        let (disconnections, disconnected) = AsyncStream<Void>.makeStream()
        let disconnecting = Task {
            await client.disconnect()
            disconnected.yield()
        }
        defer { disconnecting.cancel() }
        // The old loop cancelled the old handler, and now waits for its end.
        var cancelIterator = cancels.makeAsyncIterator()
        try #require(await cancelIterator.next() != nil)

        let newServer = try await Self.connectToRawServer(client)
        try await newServer.send(ListRoots.request(id: Self.questionID))
        try #require(await entered.next() != nil)
        await release.open()
        var disconnectIterator = disconnections.makeAsyncIterator()
        try #require(await disconnectIterator.next() != nil)

        // The cancel finds the new handler only when its entry is still in the table.
        try await newServer.send(CancelledNotification.message(.init(requestId: Self.questionID)))
        var outcomeIterator = outcomes.makeAsyncIterator()
        #expect(await outcomeIterator.next() == Self.cancelled)
        await client.disconnect()
    }

    @Test("A late cancel in an old message loop does not cancel the handler of a new connection")
    func lateCancelOfOldLoopKeepsNewHandler() async throws {
        let marker = "old loop ended"
        let release = Gate()
        let cancelEntries = Counter()
        let rootsEntries = Counter()
        let (notices, notice) = AsyncStream<Void>.makeStream()
        let (entries, enter) = AsyncStream<Void>.makeStream()
        let (outcomes, outcome) = AsyncStream<String>.makeStream()
        let oldServer = try await Self.connectToRawServer { client in
            // This handler runs before the handler that `connect` adds, so the
            // gate holds the old loop inside the path of the first cancel.
            await client.onNotification(CancelledNotification.self) { _ in
                if await cancelEntries.increment() == 1 {
                    notice.yield()
                    await release.wait()
                }
            }
            await client.withRootsHandler {
                let isOld = await rootsEntries.increment() == 1
                enter.yield()
                await Self.holdUntilCancelled()
                if !isOld {
                    outcome.yield(Task.isCancelled ? Self.cancelled : Self.opened)
                }
                return Self.roots
            }
        }
        let client = oldServer.client
        try await oldServer.send(ListRoots.request(id: Self.questionID))
        var entered = entries.makeAsyncIterator()
        try #require(await entered.next() != nil)
        try await oldServer.send(CancelledNotification.message(.init(requestId: Self.questionID)))
        var noticeIterator = notices.makeAsyncIterator()
        try #require(await noticeIterator.next() != nil)

        let (disconnections, disconnected) = AsyncStream<Void>.makeStream()
        let disconnecting = Task {
            await client.disconnect()
            disconnected.yield()
        }
        defer { disconnecting.cancel() }
        // The stream of the old server ends when the disconnect closed the old
        // transport. Then the disconnect has the old state, and a connect is safe.
        var oldMessages = oldServer.messages.makeAsyncIterator()
        await #expect(throws: (any Error).self) {
            while try await oldMessages.next() != nil {}
        }

        let newServer = try await Self.connectToRawServer(client)
        try await newServer.send(ListRoots.request(id: Self.questionID))
        try #require(await entered.next() != nil)

        // The old loop continues the cancel that it read, and then ends.
        await release.open()
        var disconnectIterator = disconnections.makeAsyncIterator()
        try #require(await disconnectIterator.next() != nil)
        outcome.yield(marker)

        try await newServer.send(CancelledNotification.message(.init(requestId: Self.questionID)))
        var outcomeIterator = outcomes.makeAsyncIterator()
        #expect(await outcomeIterator.next() == marker)
        #expect(await outcomeIterator.next() == Self.cancelled)
        await client.disconnect()
    }

    @Test("The late end of an old message loop does not cancel the handlers of a new connection")
    func lateEndOfOldLoopKeepsNewHandlers() async throws {
        let marker = "old loop ended"
        let release = Gate()
        let (notices, notice) = AsyncStream<Void>.makeStream()
        let (entries, enter) = AsyncStream<Void>.makeStream()
        let (outcomes, outcome) = AsyncStream<String>.makeStream()
        let oldServer = try await Self.connectToRawServer { client in
            // The old loop runs this handler inline, so the gate holds the old loop.
            await client.onNotification(LogMessageNotification.self) { _ in
                notice.yield()
                await release.wait()
            }
            await client.withRootsHandler {
                enter.yield()
                await Self.holdUntilCancelled()
                outcome.yield(Task.isCancelled ? Self.cancelled : Self.opened)
                return Self.roots
            }
        }
        let client = oldServer.client
        try await oldServer.send(
            LogMessageNotification.message(.init(level: .info, logger: nil, data: "hold")))
        var noticeIterator = notices.makeAsyncIterator()
        try #require(await noticeIterator.next() != nil)

        let (disconnections, disconnected) = AsyncStream<Void>.makeStream()
        let disconnecting = Task {
            await client.disconnect()
            disconnected.yield()
        }
        defer { disconnecting.cancel() }
        // The stream of the old server ends when the disconnect closed the old
        // transport. Then the disconnect has the old state, and a connect is safe.
        var oldMessages = oldServer.messages.makeAsyncIterator()
        await #expect(throws: (any Error).self) {
            while try await oldMessages.next() != nil {}
        }

        let newServer = try await Self.connectToRawServer(client)
        try await newServer.send(ListRoots.request(id: Self.questionID))
        var entered = entries.makeAsyncIterator()
        try #require(await entered.next() != nil)

        // The old loop continues, ends, and cancels the handlers of its own connection.
        await release.open()
        var disconnectIterator = disconnections.makeAsyncIterator()
        try #require(await disconnectIterator.next() != nil)
        outcome.yield(marker)

        try await newServer.send(CancelledNotification.message(.init(requestId: Self.questionID)))
        var outcomeIterator = outcomes.makeAsyncIterator()
        #expect(await outcomeIterator.next() == marker)
        #expect(await outcomeIterator.next() == Self.cancelled)
        await client.disconnect()
    }

    @Test("A notification with another method and the ID of a held request does not cancel its handler")
    func otherNotificationDoesNotCancel() async throws {
        let (gate, openGate) = AsyncStream<Void>.makeStream()
        defer { openGate.finish() }
        let (entries, enter) = AsyncStream<Void>.makeStream()
        let (outcomes, outcome) = AsyncStream<String>.makeStream()
        let server = try await Self.connectToRawServer { client in
            await client.withRootsHandler {
                enter.yield()
                for await _ in gate {}
                outcome.yield(Task.isCancelled ? Self.cancelled : Self.opened)
                return Self.roots
            }
        }
        var messages = server.messages.makeAsyncIterator()
        try await server.send(ListRoots.request(id: Self.questionID))
        var entered = entries.makeAsyncIterator()
        try #require(await entered.next() != nil)

        let notification: [String: Any] = [
            "jsonrpc": "2.0", "method": "notifications/acme/progress",
            "params": ["requestId": "\(Self.questionID)"],
        ]
        try await server.send(data: JSONSerialization.data(withJSONObject: notification))
        // The client reads its messages in order. So, when the answer to this
        // request comes, the client has handled the notification.
        let syncID: ID = "sync"
        try await server.send(Ping.request(id: syncID))
        let sync = try #require(try await RawServer.nextResponse(&messages))
        try #require(sync.id == "\(syncID)")

        openGate.finish()
        var outcomeIterator = outcomes.makeAsyncIterator()
        #expect(await outcomeIterator.next() == Self.opened)
        await server.client.disconnect()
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
                await Self.holdUntilCancelled()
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

        // The test waits on `disconnections`, not on the task, so that a
        // cancel of the test ends the wait.
        let (disconnections, disconnected) = AsyncStream<Void>.makeStream()
        let disconnecting = Task {
            await connection.client.disconnect()
            await events.record("disconnected")
            disconnected.yield()
        }
        defer { disconnecting.cancel() }
        var outcomeIterator = outcomes.makeAsyncIterator()
        for _ in 0..<questionCount {
            #expect(await outcomeIterator.next() == Self.cancelled)
        }
        await events.record("released")
        await release.open()
        var disconnectIterator = disconnections.makeAsyncIterator()
        #expect(await disconnectIterator.next() != nil)

        #expect(await events.entries == ["released", "ended", "ended", "disconnected"])
        await connection.server.stop()
        for asking in askings {
            await #expect(throws: (any Error).self) { try await Self.value(of: asking) }
        }
    }
}

/// A server that the test writes by hand: a transport and the stream of the
/// messages that the client sends to it.
struct RawServer {
    /// A response that the client sent.
    struct SentResponse {
        /// The ID of the response, as text.
        let id: String
        /// Whether the response holds an error.
        let isError: Bool
    }

    /// The client that is connected to this server.
    let client: Client
    /// The transport of the server.
    let transport: InMemoryTransport
    /// The messages that the client sends to the server.
    let messages: AsyncThrowingStream<Data, Swift.Error>

    /// Sends a request to the client.
    ///
    /// - Parameter request: The request to send.
    func send<M: MCP.Method>(_ request: Request<M>) async throws {
        try await transport.send(JSONEncoder().encode(request))
    }

    /// Sends a response to the client.
    ///
    /// - Parameter response: The response to send.
    func send<M: MCP.Method>(_ response: Response<M>) async throws {
        try await transport.send(JSONEncoder().encode(response))
    }

    /// Sends a message that the test wrote by hand to the client.
    ///
    /// - Parameter data: The message to send.
    func send(data: Data) async throws {
        try await transport.send(data)
    }

    /// Sends a notification to the client.
    ///
    /// - Parameter notification: The notification to send.
    func send<N: MCP.Notification>(_ notification: Message<N>) async throws {
        try await transport.send(JSONEncoder().encode(notification))
    }

    /// Reads the messages of the client until a response, and gives that response.
    ///
    /// - Parameter iterator: The iterator of the messages of the client.
    /// - Returns: The response, or `nil` when the stream ends first.
    static func nextResponse(
        _ iterator: inout AsyncThrowingStream<Data, Swift.Error>.AsyncIterator
    ) async throws -> SentResponse? {
        while let data = try await iterator.next() {
            let object = try JSONSerialization.jsonObject(with: data) as? [String: Any]
            if let object, object["method"] == nil {
                return SentResponse(
                    id: "\(object["id"] ?? "none")", isError: object["error"] != nil)
            }
        }
        return nil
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

/// A count that tasks can increase at the same time.
actor Counter {
    /// The count.
    private(set) var count = 0

    /// Adds 1 to the count.
    ///
    /// - Returns: The count after the addition.
    @discardableResult
    func increment() -> Int {
        count += 1
        return count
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
