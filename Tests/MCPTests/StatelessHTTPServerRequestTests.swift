import Foundation
import Logging
import Testing

@testable import MCP

/// A request of the server to the client, with a transport that has no stream
/// for it.
@Suite("StatelessHTTPServerTransport and requests of the server")
struct StatelessHTTPServerRequestTests {
    private enum Outcome: Equatable {
        /// The transport took the request and gave no error. No client gets the
        /// request, so the handler waits with no end.
        case handlerWaits
        case handlerGotError(String)
    }

    /// Tells when the HTTP transport takes a request of the server with no error.
    private actor ObservedTransport: Transport {
        nonisolated let logger = Logger(label: "test", factory: { _ in SwiftLogNoOpLogHandler() })
        private let http: StatelessHTTPServerTransport
        private let incoming: AsyncThrowingStream<Data, Swift.Error>
        private let outcome: AsyncStream<Outcome>.Continuation

        init(_ http: StatelessHTTPServerTransport, outcome: AsyncStream<Outcome>.Continuation) async {
            self.http = http
            self.outcome = outcome
            incoming = await http.receive()
        }

        func connect() async throws { try await http.connect() }

        func disconnect() async { await http.disconnect() }

        func send(_ data: Data) async throws {
            try await http.send(data)
            if case .request = JSONRPCMessageKind(data: data) { outcome.yield(.handlerWaits) }
        }

        func receive() -> AsyncThrowingStream<Data, Swift.Error> { incoming }
    }

    private static func post(
        _ http: StatelessHTTPServerTransport, _ message: [String: Any]
    ) async throws -> HTTPResponse {
        let body = try JSONSerialization.data(
            withJSONObject: message.merging(["jsonrpc": "2.0"]) { old, _ in old })
        return await http.handleRequest(
            HTTPRequest(method: "POST", headers: [HTTPHeaderName.contentType: ContentType.json], body: body))
    }

    @Test("A question in a call gives the handler an error, and the call ends")
    func questionInACall() async throws {
        let http = StatelessHTTPServerTransport(
            validationPipeline: StandardValidationPipeline(validators: []))
        let (outcomes, outcome) = AsyncStream<Outcome>.makeStream()
        let server = Server(name: "asking", version: "1.0", capabilities: .init(tools: .init()))
        await server.withMethodHandler(CallTool.self) { [weak server] _ in
            do {
                _ = try await server?.requestElicitation(
                    message: "name?", requestedSchema: .init(properties: ["answer": ["type": "string"]]))
            } catch {
                outcome.yield(.handlerGotError("\(error.localizedDescription)"))
                throw error
            }
            return .init(content: [])
        }
        try await server.start(transport: await ObservedTransport(http, outcome: outcome))
        _ = try await Self.post(
            http,
            [
                "id": "init", "method": "initialize",
                "params": [
                    "protocolVersion": "2025-11-25",
                    "capabilities": ["elicitation": ["form": [String: Any]()]],
                    "clientInfo": ["name": "test", "version": "1.0"],
                ] as [String: Any],
            ])

        let call = Task {
            try await Self.post(http, ["id": "call", "method": "tools/call", "params": ["name": "ask"]])
        }
        // The first outcome shows the result with no wait: the transport took
        // the request, or the handler got an error.
        var iterator = outcomes.makeAsyncIterator()
        let first = try #require(await iterator.next())
        guard case .handlerGotError(let text) = first else {
            Issue.record("The handler waits for an answer that cannot come")
            await server.stop()
            return
        }
        #expect(text.contains("elicitation/create"))
        #expect(text.contains("StatelessHTTPServerTransport"))

        let body = try #require(try await call.value.bodyData)
        let answer = try #require(try JSONSerialization.jsonObject(with: body) as? [String: Any])
        #expect(answer["id"] as? String == "call")
        let error = try #require(answer["error"] as? [String: Any])
        #expect((error["message"] as? String)?.contains("elicitation/create") == true)
        await server.stop()
    }

    @Test("A notification gives no error")
    func notification() async throws {
        let http = StatelessHTTPServerTransport()
        try await http.connect()
        try await http.send(Data(#"{"jsonrpc":"2.0","method":"notifications/progress"}"#.utf8))
        await http.disconnect()
    }
}
