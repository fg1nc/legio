package io.fginc.legio.stress;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** The Markdown report of a run, its charts and its summary, written into one directory. */
final class Report {
    private Report() {}

    /** Why a run fails, empty when it passes. */
    static List<String> failures(Results results, Comparison comparison) {
        var out = new ArrayList<String>();
        var v = results.verification;
        if (v == null) out.add("vérification finale non faite" + note(results.verificationNote));
        else if (!v.valid())
            out.add("vérification de l'historique en échec : " + v.lost() + " perdue(s), " + v.unverified()
                    + " non vérifiée(s), " + v.invented() + " inventée(s), " + v.regressions() + " régression(s)"
                    + note(results.verificationNote));
        for (var outcome : results.faults)
            if (outcome.failed())
                out.add("panne " + outcome.fault().kind().id + " : " + outcome.status() + note(outcome.note()));
        if (comparison != null)
            for (var check : comparison.checks())
                if (!check.ok())
                    out.add("régression " + check.metric() + " : " + signed(check.changePercent()) + " (seuil "
                            + signed(check.limitPercent()) + ")");
        return out;
    }

    private static String note(String note) {
        return note == null || note.isBlank() ? "" : " (" + note + ")";
    }

    static String signed(double percent) {
        return String.format(Locale.ROOT, "%+.1f %%", percent);
    }

    static String ms(long micros) {
        return String.format(Locale.ROOT, "%.2f", micros / 1000.0);
    }

    static void write(Path dir, Results results, Comparison comparison, String baselineNote) throws IOException {
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("throughput.svg"), Charts.throughput(results, 5), StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("latency.svg"), Charts.latency(results), StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("memory.svg"), Charts.memory(results), StandardCharsets.UTF_8);
        Files.writeString(
                dir.resolve("stress.properties"), Results.text(results.summary()), StandardCharsets.ISO_8859_1);
        Files.writeString(
                dir.resolve("report.md"), markdown(results, comparison, baselineNote), StandardCharsets.UTF_8);
    }

    static String markdown(Results results, Comparison comparison, String baselineNote) {
        var md = new StringBuilder();
        var failures = failures(results, comparison);
        md.append("# Essai en charge de Legio ")
                .append(results.meta.getOrDefault("version", "?"))
                .append("\n\n");
        md.append(failures.isEmpty() ? "**Verdict : réussi.**" : "**Verdict : échec.**")
                .append("\n\n");
        for (String failure : failures) md.append("- ").append(failure).append('\n');
        if (!failures.isEmpty()) md.append('\n');

        md.append("## Banc\n\n| Réglage | Valeur |\n|---|---|\n");
        for (var entry : results.meta.entrySet())
            md.append("| ")
                    .append(entry.getKey())
                    .append(" | ")
                    .append(entry.getValue())
                    .append(" |\n");

        md.append(
                "\n## Paliers de charge\n\nChaque palier garde le même nombre de clients simultanés, sans think time ;"
                        + " pas de panne pendant les paliers.\n\n");
        md.append("| Palier | Clients | Durée (s) | Débit (op/s) | Erreurs | p50 (ms) | p99 (ms) | max (ms) |\n");
        md.append("|---|---:|---:|---:|---:|---:|---:|---:|\n");
        var saturation = results.saturation();
        var steps = new ArrayList<>(results.ramp);
        if (results.plateau != null) steps.add(results.plateau);
        for (var step : steps) {
            var all = step.all();
            md.append("| ")
                    .append(step.name())
                    .append(step == saturation ? " (saturation)" : "")
                    .append(" | ")
                    .append(step.concurrency())
                    .append(" | ")
                    .append(Results.number(step.seconds()))
                    .append(" | ")
                    .append(Results.number(step.throughput()))
                    .append(" | ")
                    .append(all.errors())
                    .append(" | ")
                    .append(ms(all.p50()))
                    .append(" | ")
                    .append(ms(all.p99()))
                    .append(" | ")
                    .append(ms(all.max()))
                    .append(" |\n");
        }
        md.append("\n![Débit et erreurs](throughput.svg)\n\n![Latences par palier](latency.svg)\n");

        if (saturation != null) {
            md.append("\n## Par opération, au palier de saturation (")
                    .append(saturation.concurrency())
                    .append(" clients)\n\n| Opération | Réussies | Erreurs | p50 (ms) | p99 (ms) | max (ms) |\n")
                    .append("|---|---:|---:|---:|---:|---:|\n");
            for (var op : saturation.ops())
                md.append("| ")
                        .append(op.op())
                        .append(" | ")
                        .append(op.count())
                        .append(" | ")
                        .append(op.errors())
                        .append(" | ")
                        .append(ms(op.p50()))
                        .append(" | ")
                        .append(ms(op.p99()))
                        .append(" | ")
                        .append(ms(op.max()))
                        .append(" |\n");
        }

        md.append("\n## Pannes pendant le plateau\n\n");
        if (results.faults.isEmpty()) md.append("Aucune panne demandée.\n");
        else {
            md.append(
                    "| Panne | Victime(s) | Début (s) | Réparée (s) | Erreurs pendant | Retour à SAFE (s) | État |\n");
            md.append("|---|---|---:|---:|---:|---:|---|\n");
            for (var outcome : results.faults) {
                var fault = outcome.fault();
                md.append("| ")
                        .append(fault.kind().description)
                        .append(" | ")
                        .append(fault.victims())
                        .append(" | ")
                        .append(outcome.startSecond() < 0 ? "—" : outcome.startSecond())
                        .append(" | ")
                        .append(outcome.repairedSecond() < 0 ? "—" : outcome.repairedSecond())
                        .append(" | ")
                        .append(outcome.errors())
                        .append(" | ")
                        .append(outcome.safeSeconds() < 0 ? "—" : Results.number(outcome.safeSeconds()))
                        .append(" | ")
                        .append(outcome.status())
                        .append(note(outcome.note()))
                        .append(" |\n");
            }
        }

        md.append("\n## Ressources par serveur\n\n");
        Map<String, double[]> peaks = new LinkedHashMap<>();
        for (Sample sample : results.samples) {
            double[] peak = peaks.computeIfAbsent(sample.node(), k -> new double[3]);
            peak[0] = Math.max(peak[0], sample.cpuPercent());
            peak[1] = Math.max(peak[1], sample.memoryBytes() / (1024.0 * 1024));
            peak[2]++;
        }
        if (peaks.isEmpty()) md.append("Aucun relevé.\n");
        else {
            md.append("| Serveur | CPU max (% d'un cœur) | Mémoire max (Mio) | Relevés |\n|---|---:|---:|---:|\n");
            peaks.entrySet().stream()
                    .sorted(Map.Entry.comparingByKey())
                    .forEach(e -> md.append("| ")
                            .append(e.getKey())
                            .append(" | ")
                            .append(Results.number(e.getValue()[0]))
                            .append(" | ")
                            .append(Math.round(e.getValue()[1]))
                            .append(" | ")
                            .append((long) e.getValue()[2])
                            .append(" |\n"));
            md.append("\n![Mémoire par VM](memory.svg)\n");
        }

        md.append("\n## Vérification des écritures confirmées\n\n");
        var v = results.verification;
        if (v == null)
            md.append("Non faite").append(note(results.verificationNote)).append(".\n");
        else {
            md.append(
                            "| Confirmées | Lectures | Erreurs (pendant la charge) | Perdues | Non vérifiées | Inventées | Régressions |\n")
                    .append("|---:|---:|---:|---:|---:|---:|---:|\n| ")
                    .append(v.acknowledged())
                    .append(" | ")
                    .append(v.reads())
                    .append(" | ")
                    .append(v.errors())
                    .append(" | ")
                    .append(v.lost())
                    .append(" | ")
                    .append(v.unverified())
                    .append(" | ")
                    .append(v.invented())
                    .append(" | ")
                    .append(v.regressions())
                    .append(" |\n\nVérificateur d'historique de `legio-chaos` : chaque écriture confirmée garde une clé"
                            + " témoin, relue après le retour de tous les membres.\n");
        }

        md.append("\n## Comparaison avec la version précédente\n\n");
        if (comparison == null)
            md.append(baselineNote == null ? "Pas de rapport précédent." : baselineNote)
                    .append('\n');
        else {
            md.append("Référence : ")
                    .append(comparison.previousVersion())
                    .append(". Mesures prises sur les paliers, sans panne.\n\n")
                    .append(
                            "| Mesure | Précédente | Actuelle | Écart | Seuil | État |\n|---|---:|---:|---:|---:|---|\n");
            for (var check : comparison.checks())
                md.append("| ")
                        .append(check.metric())
                        .append(" | ")
                        .append(Results.number(check.previous()))
                        .append(" | ")
                        .append(Results.number(check.current()))
                        .append(" | ")
                        .append(signed(check.changePercent()))
                        .append(" | ")
                        .append(signed(check.limitPercent()))
                        .append(" | ")
                        .append(check.ok() ? "ok" : "**régression**")
                        .append(" |\n");
        }
        String command = results.meta.get("command");
        if (command != null) md.append("\n## Rejouer\n\n```\n").append(command).append("\n```\n");
        return md.toString();
    }
}
