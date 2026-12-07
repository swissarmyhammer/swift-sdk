import Foundation
import Logging
import Testing

@testable import MCP

/// The stream of each message of the server, when the client has no standalone
/// GET stream yet. Each test has a fixed order: it opens the GET stream only
/// after the transport has the message.
///
/// A request or a notification that belongs to a call goes on the answer stream
/// of that call. All other messages go on the standalone GET stream.
@Suite("StatefulHTTPServerTransport messages before the first GET")
struct HTTPServerEarlyMessageTests {
    // MARK: - Helpers

    /// A JSON-RPC message or a priming event of an SSE stream.
    private struct Event {
        let id: String
        let message: [String: Any]?

        var method: String? { message?["method"] as? String }

        init(_ chunk: Data) {
            let lines = String(decoding: chunk, as: UTF8.self).split(separator: "\n")
            func field(_ name: String) -> String? {
                lines.first { $0.hasPrefix("\(name): ") }.map { String($0.dropFirst(name.count + 2)) }
            }
            id = field("id") ?? ""
            message = field("data").flatMap {
                try? JSONSerialization.jsonObject(with: Data($0.utf8)) as? [String: Any]
            }
        }
    }

    /// Reads the messages of an SSE stream, with no priming events.
    private struct MessageReader {
        private var iterator: AsyncThrowingStream<Data, Swift.Error>.Iterator

        init(_ response: HTTPResponse) throws {
            guard case .stream(let stream, _) = response else {
                throw MCPError.internalError("The response has no stream: \(response.statusCode)")
            }
            iterator = stream.makeAsyncIterator()
        }

        mutating func next() async throws -> Event? {
            while let chunk = try await iterator.next() {
                let event = Event(chunk)
                if event.message != nil { return event }
            }
            return nil
        }
    }

    /// A transport that tells when the HTTP transport has each request of the
    /// server.
    private actor ObservedTransport: Transport {
        nonisolated let logger = Logger(label: "test", factory: { _ in SwiftLogNoOpLogHandler() })
        nonisolated let serverRequests: AsyncStream<Void>
        private let http: StatefulHTTPServerTransport
        private let incoming: AsyncThrowingStream<Data, Swift.Error>
        private let sent: AsyncStream<Void>.Continuation

        init(_ http: StatefulHTTPServerTransport) async {
            self.http = http
            incoming = await http.receive()
            (serverRequests, sent) = AsyncStream.makeStream()
        }

        func connect() async throws { try await http.connect() }

        func disconnect() async { await http.disconnect() }

        func send(_ data: Data) async throws {
            try await http.send(data)
            if case .request = JSONRPCMessageKind(data: data) { sent.yield() }
        }

        func receive() -> AsyncThrowingStream<Data, Swift.Error> { incoming }
    }

    private static func makeTransport() -> StatefulHTTPServerTransport {
        StatefulHTTPServerTransport(validationPipeline: StandardValidationPipeline(validators: []))
    }

    private static func get(
        _ transport: StatefulHTTPServerTransport, lastEventID: String? = nil
    ) async -> HTTPResponse {
        var headers = [HTTPHeaderName.accept: ContentType.sse]
        headers[HTTPHeaderName.lastEventID] = lastEventID
        return await transport.handleRequest(HTTPRequest(method: "GET", headers: headers))
    }

    private static func post(
        _ transport: StatefulHTTPServerTransport, _ message: [String: Any]
    ) async throws -> HTTPResponse {
        let body = try JSONSerialization.data(
            withJSONObject: message.merging(["jsonrpc": "2.0"]) { old, _ in old })
        return await transport.handleRequest(
            HTTPRequest(method: "POST", headers: [HTTPHeaderName.contentType: ContentType.json], body: body))
    }

    private static func notification(_ method: String) throws -> Data {
        try JSONSerialization.data(withJSONObject: ["jsonrpc": "2.0", "method": method])
    }

    /// Reads all events of a stream that is at its end.
    private static func allEvents(_ response: HTTPResponse) async throws -> [Event] {
        guard case .stream(let stream, _) = response else { return [] }
        var events: [Event] = []
        for try await chunk in stream { events.append(Event(chunk)) }
        return events
    }

    /// Starts a server with one tool, `ask`. The tool asks the user its
    /// `question`, and its result is the answer.
    private static func startAskingServer(
        _ http: StatefulHTTPServerTransport
    ) async throws -> (server: Server, requests: AsyncStream<Void>) {
        let server = Server(name: "asking", version: "1.0", capabilities: .init(tools: .init()))
        await server.withMethodHandler(CallTool.self) { [weak server] parameters in
            guard let server else { throw MCPError.connectionClosed }
            let answer = try await server.requestElicitation(
                message: parameters.arguments?["question"]?.stringValue ?? "",
                requestedSchema: .init(properties: ["answer": ["type": "string"]])
            )
            return .init(content: [
                .text(text: answer.content?["answer"]?.stringValue ?? "", annotations: nil, _meta: nil)
            ])
        }
        let transport = await ObservedTransport(http)
        try await server.start(transport: transport)

        var initialize = try MessageReader(
            try await post(
                http,
                [
                    "id": "init", "method": "initialize",
                    "params": [
                        "protocolVersion": "2025-11-25",
                        "capabilities": ["elicitation": ["form": [String: Any]()]],
                        "clientInfo": ["name": "test", "version": "1.0"],
                    ] as [String: Any],
                ]))
        _ = try #require(await initialize.next())
        _ = try await post(http, ["method": "notifications/initialized"])
        return (server, transport.serverRequests)
    }

    private static func call(
        _ question: String, _ http: StatefulHTTPServerTransport
    ) async throws -> HTTPResponse {
        try await post(
            http,
            [
                "id": question, "method": "tools/call",
                "params": ["name": "ask", "arguments": ["question": question]] as [String: Any],
            ])
    }

    private static func ask(
        _ question: String, _ http: StatefulHTTPServerTransport
    ) async throws -> MessageReader {
        try MessageReader(try await call(question, http))
    }

    /// Answers a question of the server with the text `answer to <question>`.
    private static func answer(_ event: Event, _ http: StatefulHTTPServerTransport) async throws {
        let message = try #require(event.message)
        _ = try await post(
            http,
            [
                "id": try #require(message["id"]),
                "result": [
                    "action": "accept", "content": ["answer": "answer to \(try #require(question(event)))"],
                ] as [String: Any],
            ])
    }

    private static func question(_ event: Event?) -> String? {
        (event?.message?["params"] as? [String: Any])?["message"] as? String
    }

    private static func resultText(_ event: Event?) -> String? {
        let result = event?.message?["result"] as? [String: Any]
        return (result?["content"] as? [[String: Any]])?.first?["text"] as? String
    }

    // MARK: - Tests

    @Test("A question of a call comes on the answer stream of the call, and only there")
    func questionOfACall() async throws {
        let http = Self.makeTransport()
        let (server, requests) = try await Self.startAskingServer(http)
        var call = try await Self.ask("name?", http)
        var sent = requests.makeAsyncIterator()
        _ = await sent.next()

        // The mark is the first message of the GET stream, so the question is
        // not there. This check is first: it fails, and does not wait, when the
        // question is on the wrong stream.
        var events = try MessageReader(await Self.get(http))
        try await http.send(Self.notification("notifications/mark"))
        try #require(await events.next()?.method == "notifications/mark")

        let question = try #require(await call.next())
        try #require(Self.question(question) == "name?")
        try await Self.answer(question, http)
        #expect(Self.resultText(try await call.next()) == "answer to name?")
        #expect(try await call.next()?.message == nil)
        await server.stop()
    }

    @Test("Two calls at the same time each get their own question")
    func questionsOfTwoCalls() async throws {
        let http = Self.makeTransport()
        let (server, requests) = try await Self.startAskingServer(http)
        var sent = requests.makeAsyncIterator()
        var firstCall = try await Self.ask("one?", http)
        _ = await sent.next()
        var secondCall = try await Self.ask("two?", http)
        _ = await sent.next()

        var events = try MessageReader(await Self.get(http))
        try await http.send(Self.notification("notifications/mark"))
        try #require(await events.next()?.method == "notifications/mark")

        let first = try #require(await firstCall.next())
        try #require(Self.question(first) == "one?")
        let second = try #require(await secondCall.next())
        try #require(Self.question(second) == "two?")
        // The answers come in the other order, and each call gets its own.
        try await Self.answer(second, http)
        #expect(Self.resultText(try await secondCall.next()) == "answer to two?")
        try await Self.answer(first, http)
        #expect(Self.resultText(try await firstCall.next()) == "answer to one?")
        await server.stop()
    }

    @Test("A question after the end of its call comes on the GET stream")
    func questionAfterTheEndOfTheCall() async throws {
        let http = Self.makeTransport()
        let (server, requests) = try await Self.startAskingServer(http)
        let (callEnded, endCall) = AsyncStream<Void>.makeStream()
        let (answers, answered) = AsyncStream<String?>.makeStream()
        await server.withMethodHandler(CallTool.self) { [weak server] _ in
            // This task has the handler context of the call.
            Task {
                for await _ in callEnded { break }
                #expect(Server.currentHandlerContext?.id == "late?")
                let answer = try? await server?.requestElicitation(
                    message: "late?", requestedSchema: .init(properties: ["answer": ["type": "string"]]))
                answered.yield(answer?.content?["answer"]?.stringValue)
            }
            return .init(content: [.text(text: "ended", annotations: nil, _meta: nil)])
        }
        var call = try await Self.ask("late?", http)
        #expect(Self.resultText(try await call.next()) == "ended")
        endCall.yield()
        var sent = requests.makeAsyncIterator()
        _ = await sent.next()

        var events = try MessageReader(await Self.get(http))
        try await http.send(Self.notification("notifications/mark"))
        let question = try #require(await events.next())
        try #require(Self.question(question) == "late?")
        try await Self.answer(question, http)
        var answer = answers.makeAsyncIterator()
        #expect(await answer.next() == "answer to late?")
        await server.stop()
    }

    @Test("The notifications of a call come on the answer stream of the call, and only there")
    func notificationsOfACall() async throws {
        let http = Self.makeTransport()
        let (server, _) = try await Self.startAskingServer(http)
        await server.withMethodHandler(CallTool.self) { [weak server] _ in
            try await server?.notify(
                ProgressNotification.message(.init(progressToken: .string("token"), progress: 1)))
            try await server?.notify(LogMessageNotification.message(.init(level: .info, data: "half")))
            return .init(content: [.text(text: "done", annotations: nil, _meta: nil)])
        }
        // The call has its result after the notifications, so a read of the
        // stream to its end does not wait for a notification.
        let call = try await Self.allEvents(try await Self.call("work", http)).filter { $0.message != nil }
        #expect(call.map(\.method) == ["notifications/progress", "notifications/message", nil])
        #expect(Self.resultText(call.last) == "done")

        var events = try MessageReader(await Self.get(http))
        try await http.send(Self.notification("notifications/mark"))
        #expect(try await events.next()?.method == "notifications/mark")
        await server.stop()
    }

    @Test("A notification after the end of its call comes on the GET stream")
    func notificationAfterTheEndOfTheCall() async throws {
        let http = Self.makeTransport()
        let (server, _) = try await Self.startAskingServer(http)
        let (callEnded, endCall) = AsyncStream<Void>.makeStream()
        let (notifications, notified) = AsyncStream<Void>.makeStream()
        await server.withMethodHandler(CallTool.self) { [weak server] _ in
            // This task has the handler context of the call.
            Task {
                for await _ in callEnded { break }
                try await server?.notify(LogMessageNotification.message(.init(level: .info, data: "late")))
                notified.yield()
            }
            return .init(content: [.text(text: "ended", annotations: nil, _meta: nil)])
        }
        let call = try await Self.allEvents(try await Self.call("work", http))
        #expect(Self.resultText(call.last) == "ended")
        endCall.yield()
        for await _ in notifications { break }

        var events = try MessageReader(await Self.get(http))
        try await http.send(Self.notification("notifications/mark"))
        #expect(try await events.next()?.method == "notifications/message")
        #expect(try await events.next()?.method == "notifications/mark")
        await server.stop()
    }

    @Test("A cancel ends the wait for an answer, and the client gets a cancel of the question")
    func cancelOfAQuestion() async throws {
        let http = Self.makeTransport()
        let (server, requests) = try await Self.startAskingServer(http)
        var sent = requests.makeAsyncIterator()
        let asking = Task {
            try await server.requestElicitation(
                message: "never?", requestedSchema: .init(properties: ["answer": ["type": "string"]]))
        }
        // The fixed order: the transport has the question, then the cancel.
        _ = await sent.next()
        asking.cancel()
        await #expect(throws: CancellationError.self) { try await asking.value }

        var events = try MessageReader(await Self.get(http))
        let question = try #require(await events.next())
        try #require(Self.question(question) == "never?")
        let cancel = try #require(await events.next())
        #expect(cancel.method == "notifications/cancelled")
        let questionID = try #require(question.message?["id"] as? String)
        #expect((cancel.message?["params"] as? [String: Any])?["requestId"] as? String == questionID)
        await server.stop()
    }

    @Test("A cancel of a call ends the question of its handler, on the stream of the call")
    func cancelOfACallWithAQuestion() async throws {
        let http = Self.makeTransport()
        let (server, requests) = try await Self.startAskingServer(http)
        let (outcomes, outcome) = AsyncStream<String>.makeStream()
        await server.withMethodHandler(CallTool.self) { [weak server] _ in
            do {
                _ = try await server?.requestElicitation(
                    message: "never?", requestedSchema: .init(properties: ["answer": ["type": "string"]]))
                outcome.yield("answered")
            } catch {
                outcome.yield("\(type(of: error))")
                throw error
            }
            return .init(content: [])
        }
        var call = try await Self.ask("work", http)
        var sent = requests.makeAsyncIterator()
        _ = await sent.next()
        let question = try #require(await call.next())
        try #require(Self.question(question) == "never?")

        _ = try await Self.post(
            http, ["method": "notifications/cancelled", "params": ["requestId": "work"]])
        var outcomeIterator = outcomes.makeAsyncIterator()
        #expect(await outcomeIterator.next() == "CancellationError")
        let cancel = try #require(await call.next())
        #expect(cancel.method == "notifications/cancelled")
        let questionID = try #require(question.message?["id"] as? String)
        #expect((cancel.message?["params"] as? [String: Any])?["requestId"] as? String == questionID)
        await server.stop()
    }

    @Test("A call of a different server with the same ID does not get the question")
    func questionInACallOfADifferentServer() async throws {
        let http = Self.makeTransport()
        let (server, requests) = try await Self.startAskingServer(http)
        var sent = requests.makeAsyncIterator()
        var call = try await Self.ask("same", http)
        _ = await sent.next()

        // A handler of `other` has a call with the same ID, and asks through
        // `server`.
        let other = Server(name: "other", version: "1.0")
        let context = Server.HandlerContext(id: "same", httpContext: nil, server: other)
        let asked = Server.$currentHandlerContext.withValue(context) {
            Task {
                try await server.requestElicitation(
                    message: "other?", requestedSchema: .init(properties: ["answer": ["type": "string"]]))
            }
        }
        _ = await sent.next()

        var events = try MessageReader(await Self.get(http))
        try await http.send(Self.notification("notifications/mark"))
        let question = try #require(await events.next())
        try #require(Self.question(question) == "other?")
        try await Self.answer(question, http)
        #expect(try await asked.value.content?["answer"]?.stringValue == "answer to other?")

        let own = try #require(await call.next())
        try #require(Self.question(own) == "same")
        try await Self.answer(own, http)
        #expect(Self.resultText(try await call.next()) == "answer to same")
        await server.stop()
    }

    @Test("A question of a call with a closed stream comes when the client resumes the stream")
    func questionAfterTheStreamOfTheCallClosed() async throws {
        let http = Self.makeTransport()
        try await http.connect()
        let call = try await Self.post(http, ["id": "call", "method": "tools/call"])
        await http.closeSSEStream(forRequestID: "call")
        let priming = try #require(await Self.allEvents(call).first)

        let question = try JSONSerialization.data(
            withJSONObject: ["jsonrpc": "2.0", "id": "question", "method": "elicitation/create"])
        try await Server.$callOfOutgoingMessage.withValue("call") { try await http.send(question) }

        var events = try MessageReader(await Self.get(http))
        try await http.send(Self.notification("notifications/mark"))
        try #require(await events.next()?.method == "notifications/mark")
        var resumed = try MessageReader(await Self.get(http, lastEventID: priming.id))
        #expect(try await resumed.next()?.method == "elicitation/create")
        await http.disconnect()
    }

    @Test("A message before the GET comes one time, also after a reconnect")
    func earlyMessagesComeOneTime() async throws {
        let http = Self.makeTransport()
        try await http.connect()
        try await http.send(Self.notification("notifications/one"))
        try await http.send(Self.notification("notifications/two"))

        let first = await Self.get(http)
        try await http.send(Self.notification("notifications/three"))
        // A second GET with no event ID gets a conflict, and not the messages.
        #expect(await Self.get(http).statusCode == 409)
        guard case .stream(let stream, _) = first else {
            Issue.record("Expected a stream")
            return
        }
        // The messages, the priming event, then the later message.
        var events: [Event] = []
        for try await chunk in stream {
            events.append(Event(chunk))
            if events.last?.method == "notifications/three" { break }
        }
        #expect(events.map(\.method) == ["notifications/one", "notifications/two", nil, "notifications/three"])
        try #require(events.count == 4)

        // A reconnect gives only what came after the last event of the client.
        let resumed = [
            await Self.get(http, lastEventID: events[0].id),
            await Self.get(http, lastEventID: events[2].id),
            await Self.get(http, lastEventID: events[3].id),
        ]
        let expected = [
            ["notifications/two", "notifications/three"], ["notifications/three"], [],
        ]
        for (response, methods) in zip(resumed, expected) {
            guard case .stream(let stream, _) = response else {
                Issue.record("Expected a stream")
                continue
            }
            var received: [String] = []
            // The priming event is the last event of a reconnect.
            for try await chunk in stream {
                guard let method = Event(chunk).method else { break }
                received.append(method)
            }
            #expect(received == methods)
        }
        await http.disconnect()
    }

    @Test("A GET with no earlier message gets only the priming event")
    func noEarlyMessage() async throws {
        let http = Self.makeTransport()
        try await http.connect()
        let response = await Self.get(http)
        await http.disconnect()
        let events = try await Self.allEvents(response)
        #expect(events.count == 1)
        #expect(events.first?.message == nil)
    }
}
