// Swift on macOS 13+. No external dependencies.
import Foundation

final class NoRedirect: NSObject, URLSessionTaskDelegate {
    func urlSession(_ session: URLSession, task: URLSessionTask,
                    willPerformHTTPRedirection response: HTTPURLResponse,
                    newRequest request: URLRequest,
                    completionHandler: @escaping @Sendable (URLRequest?) -> Void) {
        completionHandler(nil)
    }
}

struct ClientError: Error, CustomStringConvertible {
    let description: String
}

let env = ProcessInfo.processInfo.environment
let session = URLSession(configuration: .ephemeral, delegate: NoRedirect(), delegateQueue: nil)
defer { session.invalidateAndCancel() }

@discardableResult
func entry(_ method: String, _ name: String, _ key: String, value: Data? = nil) async throws -> Data {
    guard let base = URL(string: env["LEGIO_URL"] ?? "http://127.0.0.1:8080") else {
        throw ClientError(description: "Invalid LEGIO_URL")
    }
    let url = base.appending(path: "v1/maps").appending(component: name)
                  .appending(path: "entries").appending(component: key)
    var request = URLRequest(url: url, timeoutInterval: 15)
    request.httpMethod = method
    request.httpBody = value
    request.setValue("text/plain; charset=utf-8", forHTTPHeaderField: "Content-Type")
    if let token = env["LEGIO_HTTP_TOKEN"], !token.isEmpty {
        request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
    }
    let (data, response) = try await session.data(for: request)
    guard let http = response as? HTTPURLResponse else { throw URLError(.badServerResponse) }
    guard http.statusCode == 200 || (method == "PUT" && http.statusCode == 201) else {
        throw ClientError(description: "\(method) returned HTTP \(http.statusCode)")
    }
    return data
}

do {
    let key = "été + /?" + UUID().uuidString
    let value = Data("Paris\n".utf8)
    try await entry("PUT", "cities", key, value: value)
    let result = await Task { try await entry("GET", "cities", key) }.result
    try await entry("DELETE", "cities", key)
    guard try result.get() == value else { throw ClientError(description: "Incorrect value") }
    print("Legio v1 OK")
} catch {
    FileHandle.standardError.write(Data("\(error)\n".utf8))
    exit(1)
}
