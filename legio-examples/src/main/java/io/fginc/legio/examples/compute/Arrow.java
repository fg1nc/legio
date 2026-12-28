package io.fginc.legio.examples.compute;

import io.fginc.legio.Mandatum;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.python.ArrowPython;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * Deux workers échangent une table Arrow. Le second vérifie la somme dans pandas.
 *
 * <p>Requiert CPython avec {@code pyarrow}, {@code numpy} et {@code pandas} : celui de
 * {@code LEGIO_PYTHON}, sinon {@code python3}. S'il manque, la démo le dit, explique comment
 * l'installer et s'arrête sans erreur.
 */
public final class Arrow {
    public static void main(String[] args) throws Exception {
        Demos.main("arrow");
    }

    public static void run(DemoOutput out) throws Exception {
        out.step("CPython, NumPy et pandas");
        String python = System.getenv().getOrDefault("LEGIO_PYTHON", "python3");
        String missing = missingModules(python);
        if (missing != null) {
            out.error("Démo ignorée : " + missing);
            out.println("Pour l'exécuter, un CPython avec numpy, pandas et pyarrow, par exemple avec uv :");
            out.println("  uv venv --python 3.13 build/python");
            out.println("  uv pip install --python build/python/bin/python numpy pandas pyarrow");
            out.println("  LEGIO_PYTHON=\"$PWD/build/python/bin/python\" ./gradlew demo -Pdemo=arrow");
            return;
        }
        try (var cluster = DemoCluster.withSlots(2)) {
            var a = cluster.start(0);
            var b = cluster.start(1);
            cluster.awaitMembers(2, a, b);
            var producer = Mandatum.script(new ArrowPython(), "result=pa.table({'n':np.arange(7)})", new byte[0]);
            byte[] data = a.executor().submitToMember(b.localMember(), producer).join();
            var consumer = Mandatum.script(new ArrowPython(), """
                total=table.to_pandas()['n'].sum()
                assert total==21
                result=pa.table({'total':[total]})
                """, data);
            byte[] output =
                    b.executor().submitToMember(a.localMember(), consumer).join();
            Expect.that(output.length > 0, "CPython, NumPy et pandas");
            out.println("Somme vérifiée : 21 (" + output.length + " octets Arrow)");
        }
    }

    /** Why {@code python} cannot run the demo, or {@code null} when it has every module. */
    static String missingModules(String python) throws InterruptedException {
        try {
            Process check = new ProcessBuilder(python, "-c", "import numpy, pandas, pyarrow")
                    .redirectErrorStream(true)
                    .start();
            String text = new String(check.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            if (check.waitFor() == 0) {
                return null;
            }
            String last = text.strip().lines().reduce((first, second) -> second).orElse("");
            return python + " : " + last;
        } catch (IOException e) {
            return python + " introuvable (" + e.getMessage() + ")";
        }
    }
}
