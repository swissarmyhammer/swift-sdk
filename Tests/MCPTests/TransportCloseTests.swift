import Foundation
import Testing

@testable import MCP

#if canImport(System)
    import System
#else
    @preconcurrency import SystemPackage
#endif

#if !os(Linux)
    /// Stops each send in `prepareAuthorization`, which comes after the check of
    /// the transport and before the request is made, until the test lets it go.
    private final class StoppingAuthorizer: HTTPClientAuthorizer, @unchecked Sendable {
        let maxAuthorizationAttempts = 1
        let entered: AsyncStream<Void>
        private let enter: AsyncStream<Void>.Continuation
        private let release: AsyncStream<Void>
        private let releaseContinuation: AsyncStream<Void>.Continuation

        init() {
            (entered, enter) = AsyncStream.makeStream()
            (release, releaseContinuation) = AsyncStream.makeStream()
        }

        func letGo() { releaseContinuation.yield() }

        func validateEndpointSecurity(for endpoint: URL) throws {}

        func authorizationHeader(for endpoint: URL) -> String? { nil }

        func handleChallenge(
            statusCode: Int, headers: [String: String], endpoint: URL, operationKey: String?,
            session: URLSession
        ) async throws -> Bool { false }

        func prepareAuthorization(for endpoint: URL, session: URLSession) async throws {
            enter.yield()
            for await _ in release { break }
        }
    }
#endif

#if !os(Linux)
    /// A server that never answers. It tells when it has a request.
    private final class SilentURLProtocol: URLProtocol, @unchecked Sendable {
        static let (requests, received) = AsyncStream<Void>.makeStream()

        override class func canInit(with request: URLRequest) -> Bool { true }

        override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }

        override func startLoading() { Self.received.yield() }

        override func stopLoading() {}
    }
#endif

/// A transport after `disconnect()`: a send in flight, and a new `connect()`.
@Suite("Transports after a disconnect")
struct TransportCloseTests {
    #if !os(Linux)
        /// Before the correction, Foundation threw an Objective-C exception here
        /// ("Task created in a session that has been invalidated"), and the
        /// process stopped. Thus this is an exit test.
        @Test("A disconnect during a send does not stop the process, and the send fails")
        func disconnectDuringASend() async {
            await #expect(processExitsWith: .success) {
                let authorizer = StoppingAuthorizer()
                let transport = HTTPClientTransport(
                    endpoint: URL(string: "http://127.0.0.1:9/mcp")!, configuration: .ephemeral,
                    streaming: false, authorizer: authorizer)
                try await transport.connect()
                let send = Task { try await transport.send(Data(#"{"jsonrpc":"2.0","method":"x"}"#.utf8)) }

                // The fixed order: the send passed its check, then the
                // disconnect, then the send continues.
                for await _ in authorizer.entered { break }
                await transport.disconnect()
                authorizer.letGo()

                do {
                    try await send.value
                    exit(1)
                } catch MCPError.connectionClosed {
                    exit(0)
                } catch {
                    exit(2)
                }
            }
        }

        @Test("A disconnect ends a send that waits for the server")
        func disconnectDuringAWait() async throws {
            let configuration = URLSessionConfiguration.ephemeral
            configuration.protocolClasses = [SilentURLProtocol.self]
            let transport = HTTPClientTransport(
                endpoint: URL(string: "http://silent.test/mcp")!, configuration: configuration,
                streaming: false)
            try await transport.connect()
            let send = Task { try await transport.send(Data(#"{"jsonrpc":"2.0","method":"x"}"#.utf8)) }
            for await _ in SilentURLProtocol.requests { break }

            await transport.disconnect()
            await #expect(throws: MCPError.connectionClosed) { try await send.value }
        }
    #endif

    @Test("connect() after disconnect() throws: HTTPClientTransport")
    func reconnectHTTP() async throws {
        let transport = HTTPClientTransport(
            endpoint: URL(string: "http://127.0.0.1:9/mcp")!, configuration: .ephemeral, streaming: false)
        try await transport.connect()
        await transport.disconnect()
        await #expect(throws: MCPError.connectionClosed) { try await transport.connect() }
    }

    @Test("connect() after disconnect() throws: InMemoryTransport")
    func reconnectInMemory() async throws {
        let (one, two) = await InMemoryTransport.createConnectedPair()
        try await one.connect()
        try await two.connect()
        await one.disconnect()
        await #expect(throws: MCPError.connectionClosed) { try await one.connect() }
        // The peer is also closed.
        await #expect(throws: MCPError.connectionClosed) { try await two.connect() }
    }

    @Test("connect() after disconnect() throws: StdioTransport")
    func reconnectStdio() async throws {
        let pipe = Pipe()
        let transport = StdioTransport(
            input: FileDescriptor(rawValue: pipe.fileHandleForReading.fileDescriptor),
            output: FileDescriptor(rawValue: pipe.fileHandleForWriting.fileDescriptor))
        try await transport.connect()
        await transport.disconnect()
        await #expect(throws: MCPError.connectionClosed) { try await transport.connect() }
    }
}
