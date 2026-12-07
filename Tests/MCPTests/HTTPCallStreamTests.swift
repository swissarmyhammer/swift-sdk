#if !os(Linux)
    import Foundation
    import Testing

    @testable import MCP

    #if canImport(FoundationNetworking)
        import FoundationNetworking
    #endif

    /// Connects a `URLSession` to a ``StatefulHTTPServerTransport`` in this
    /// process. Each event of an answer stream goes to the client immediately.
    /// A GET gets the status 405, as from a server with no event stream.
    private final class ServerURLProtocol: URLProtocol, @unchecked Sendable {
        actor Servers {
            static let shared = Servers()
            private var transports: [String: StatefulHTTPServerTransport] = [:]
            private var refusals: [String: AsyncStream<Void>.Continuation] = [:]

            func add(
                _ transport: StatefulHTTPServerTransport, host: String,
                refused: AsyncStream<Void>.Continuation
            ) {
                transports[host] = transport
                refusals[host] = refused
            }

            func remove(host: String) {
                transports[host] = nil
                refusals[host] = nil
            }

            func answer(_ request: HTTPRequest, host: String) async -> HTTPResponse {
                guard request.method == "POST", let transport = transports[host] else {
                    refusals[host]?.yield()
                    return .error(statusCode: 405, .invalidRequest("Method Not Allowed"))
                }
                return await transport.handleRequest(request)
            }
        }

        private var loading: Task<Void, Never>?

        override class func canInit(with request: URLRequest) -> Bool { true }

        override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }

        override func startLoading() {
            let url = request.url!
            let httpRequest = HTTPRequest(
                method: request.httpMethod ?? "GET", headers: request.allHTTPHeaderFields ?? [:],
                body: request.httpBodyStream.map(Self.read) ?? request.httpBody)
            loading = Task {
                let answer = await Servers.shared.answer(httpRequest, host: url.host!)
                let response = HTTPURLResponse(
                    url: url, statusCode: answer.statusCode, httpVersion: "HTTP/1.1",
                    headerFields: answer.headers)!
                client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
                if case .stream(let stream, _) = answer {
                    do {
                        for try await chunk in stream { client?.urlProtocol(self, didLoad: chunk) }
                    } catch {
                        client?.urlProtocol(self, didFailWithError: error)
                        return
                    }
                } else if let body = answer.bodyData {
                    client?.urlProtocol(self, didLoad: body)
                }
                client?.urlProtocolDidFinishLoading(self)
            }
        }

        override func stopLoading() { loading?.cancel() }

        private static func read(_ stream: InputStream) -> Data {
            stream.open()
            defer { stream.close() }
            var data = Data()
            var buffer = [UInt8](repeating: 0, count: 4096)
            while case let count = stream.read(&buffer, maxLength: buffer.count), count > 0 {
                data.append(contentsOf: buffer[..<count])
            }
            return data
        }
    }

    /// The client and the server of this package together, with no event stream.
    @Suite("Messages of the server in a call, with no GET stream")
    struct HTTPCallStreamTests {
        /// Connects `client` to a server with one tool, `work`, and calls `work`.
        ///
        /// - Returns: The content of the result of the tool.
        private static func callWork(
            _ client: Client, streaming: Bool,
            work: @escaping @Sendable (Server) async throws -> String
        ) async throws -> [Tool.Content] {
            let host = "\(UUID().uuidString.lowercased()).test"
            let http = StatefulHTTPServerTransport()
            let (refusals, refused) = AsyncStream<Void>.makeStream()
            await ServerURLProtocol.Servers.shared.add(http, host: host, refused: refused)

            let server = Server(name: "working", version: "1.0", capabilities: .init(tools: .init()))
            await server.withMethodHandler(CallTool.self) { [weak server] _ in
                guard let server else { throw MCPError.connectionClosed }
                return .init(content: [.text(text: try await work(server), annotations: nil, _meta: nil)])
            }
            try await server.start(transport: http)

            let configuration = URLSessionConfiguration.ephemeral
            configuration.protocolClasses = [ServerURLProtocol.self]
            _ = try await client.connect(
                transport: HTTPClientTransport(
                    endpoint: URL(string: "http://\(host)/mcp")!, configuration: configuration,
                    streaming: streaming))
            if streaming {
                // The client knows that there is no event stream.
                for await _ in refusals { break }
            }

            let result = try await client.callTool(name: "work")
            await client.disconnect()
            await server.stop()
            await ServerURLProtocol.Servers.shared.remove(host: host)
            return result.content
        }

        @Test("The client answers a question from the answer stream of its call", arguments: [true, false])
        func clientAnswersAQuestionOfItsCall(streaming: Bool) async throws {
            let client = Client(
                name: "client", version: "1.0", capabilities: .init(elicitation: .init(form: .init())))
            await client.withElicitationHandler { _ in
                .init(action: .accept, content: ["answer": "Ada"])
            }
            let content = try await Self.callWork(client, streaming: streaming) { server in
                let answer = try await server.requestElicitation(
                    message: "name?", requestedSchema: .init(properties: ["answer": ["type": "string"]]))
                return answer.content?["answer"]?.stringValue ?? ""
            }
            #expect(content == [.text(text: "Ada", annotations: nil, _meta: nil)])
        }

        @Test("The client gets the progress of its call, before the result", arguments: [true, false])
        func clientGetsTheProgressOfItsCall(streaming: Bool) async throws {
            actor Received {
                var progress: [Double] = []
                func add(_ value: Double) { progress.append(value) }
            }
            let received = Received()
            let client = Client(name: "client", version: "1.0")
            await client.onNotification(ProgressNotification.self) { await received.add($0.params.progress) }
            let content = try await Self.callWork(client, streaming: streaming) { server in
                for step in 1...3 {
                    try await server.notify(
                        ProgressNotification.message(
                            .init(progressToken: .string("token"), progress: Double(step), total: 3)))
                }
                return "done"
            }
            #expect(content == [.text(text: "done", annotations: nil, _meta: nil)])
            // The client processes its messages in order, so it has all of them.
            #expect(await received.progress == [1, 2, 3])
        }
    }
#endif
