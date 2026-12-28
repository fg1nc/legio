# A Legio v1 client using only Ruby's standard library.
require "net/http"
require "securerandom"
require "uri"

def segment(text)
  URI.encode_www_form_component(text).gsub("+", "%20")
end

def entry(http, method, name, key, value = nil)
  path = "/v1/maps/#{segment(name)}/entries/#{segment(key)}"
  headers = { "Content-Type" => "text/plain; charset=utf-8" }
  token = ENV["LEGIO_HTTP_TOKEN"]
  headers["Authorization"] = "Bearer #{token}" unless token.to_s.empty?

  response = http.send_request(method, path, value&.encode("UTF-8"), headers)
  unless response.code == "200" || (method == "PUT" && response.code == "201")
    raise "#{method} returned HTTP #{response.code}"
  end

  response.body.to_s.force_encoding("UTF-8")
end

base = URI(ENV.fetch("LEGIO_URL", "http://127.0.0.1:8080"))
http = Net::HTTP.new(base.hostname, base.port)
http.use_ssl = base.scheme == "https"
http.open_timeout = http.read_timeout = http.write_timeout = 15
http.max_retries = 0

key = "été + /?#{SecureRandom.uuid}"
value = "Paris\n"
http.start do
  entry(http, "PUT", "cities", key, value)
  begin
    raise "Incorrect value" unless entry(http, "GET", "cities", key) == value
  ensure
    entry(http, "DELETE", "cities", key)
  end
end
puts "Legio v1 OK"
