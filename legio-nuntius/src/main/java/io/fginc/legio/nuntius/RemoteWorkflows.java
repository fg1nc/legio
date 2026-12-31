package io.fginc.legio.nuntius;

import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.operations.DurableForm;
import io.fginc.legio.operations.DurableForm.Option;
import io.fginc.legio.operations.OperatorReports.Format;
import io.fginc.legio.operations.WorkflowFiles;
import java.io.IOException;
import java.net.http.HttpRequest.BodyPublishers;
import java.util.ArrayList;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

record RemoteWorkflows(Nuntius client) implements WorkflowFiles {
    private String send(String operation, String file, Map<String, String> values, Format format)
            throws IOException, InterruptedException {
        var options = new ArrayList<Option>();
        options.add(new Option("file", file));
        new TreeMap<>(values).forEach((name, value) -> options.add(new Option("param." + name, value)));
        return client.post(
                "/workflows/" + operation + "?format=" + wire(format),
                "application/x-www-form-urlencoded",
                BodyPublishers.ofString(DurableForm.form(options)));
    }

    private static String wire(Format format) {
        return format.name().toLowerCase(Locale.ROOT);
    }

    @Override
    public String check(String file, Map<String, String> values, Format format)
            throws IOException, InterruptedException {
        return send("check", file, values, format);
    }

    @Override
    public String submit(String file, Map<String, String> values, Format format)
            throws IOException, InterruptedException {
        try {
            return send("submit", file, values, format);
        } catch (HttpStatusException refused) {
            if (refused.statusCode() != 504) throw refused;
            throw unknown(refused);
        } catch (java.net.ConnectException unreachable) {
            throw unreachable;
        } catch (IOException lost) {
            throw unknown(lost);
        }
    }

    private static UnknownOutcomeException unknown(IOException cause) {
        return new UnknownOutcomeException("The workflow may have been accepted: send the same file again", cause);
    }

    @Override
    public String status(String id, Format format) throws IOException, InterruptedException {
        return client.required(
                "GET", "/workflows/status?format=" + wire(format) + Nuntius.option("id", id), null, null);
    }
}
