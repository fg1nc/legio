package io.fginc.legio;

import io.fginc.legio.api.LegioException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable, versioned bundles of trusted Java classes. Every node loads a bundle on demand.
 * Class identity is private to the application, not a security sandbox.
 *
 * <pre>{@code
 * Applications apps = legio.applications();
 * apps.deploy("billing-v2", classes);                  // class files by binary name
 * legio.executor().submit(apps.task("billing-v2", "billing.Total"));
 * apps.list();                                         // [Application[id=billing-v2, classes=12, ...]]
 * apps.retain("billing-", 2);                          // keep billing-v2 and the version before it
 * apps.undeploy("billing-v1");
 * }</pre>
 *
 * <p>Each bundle is an entry of the private map of the application service, held by its primary
 * and its backups like any entry. A member that runs code of an application opens one class loader
 * for it and keeps it until the application is undeployed: it listens to the changes of that map,
 * so no member polls it.
 */
public abstract class Applications {
    protected Applications() {}

    /**
     * A deployed application, as {@link #list()} gives it.
     *
     * @param id         the application id given to {@link #deploy}
     * @param classes    number of class files
     * @param bytes      total size of the class files
     * @param deployedAt when it was deployed, read from the deploying member's clock
     */
    public record Application(String id, int classes, long bytes, Instant deployedAt) {

        /// Records an application's identity and deployment metadata.
        ///
        /// @param id the application id given to [#deploy]
        /// @param classes number of class files
        /// @param bytes total size of the class files
        /// @param deployedAt when it was deployed, read from the deploying member's clock
        public Application {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(deployedAt, "deployedAt");
        }
    }

    /// Consumes and closes a trusted class archive with bounded expanded size.
    public abstract boolean deployArchive(String id, java.io.InputStream input) throws java.io.IOException;

    /// Class files indexed by binary name. Use a new application id for each release. Classes of `java.*`
    /// and the reserved Legio packages (io.fginc.legio itself, api, spi, internal, engine and compute)
    /// are refused.
    ///
    /// @param application identifier of the deployed application
    /// @param classes class files indexed by binary class name
    /// @return `false` when the application already exists: it is never replaced, only
    ///         {@link #undeploy undeployed}
    public abstract boolean deploy(String application, Map<String, byte[]> classes);

    /// Removes an application from the cluster. This member drops its class loader at once; every other
    /// member that opened one drops it when the removal event of the map reaches it, normally within
    /// milliseconds: this method does not wait for that. Code already running with the application's
    /// classes finishes with them. Code that starts with this id once its member has dropped the loader
    /// fails with a [LegioException], `Application not deployed: <id>`. The id is free again: deploying it
    /// later stores new classes.
    ///
    /// @param application identifier of the deployed application
    /// @return `false` when no application had this id
    public abstract boolean undeploy(String application);

    /// {@return the deployed applications, sorted by id} Reads every bundle of the cluster into this JVM:
    /// a tool for operators, not for a hot path.
    public abstract List<Application> list();

    /**
     * Keeps the {@code keep} most recent applications whose id starts with {@code prefix} and
     * undeploys the others, as {@link #undeploy} does. Most recent means the latest deployment:
     * deployments are dated by the deploying member's hybrid logical clock, so a deployment made
     * after another one that its member knew of, such as the next release deployed once the
     * previous one was running, always ranks later; deployments made at the same time from two
     * machines rank by their clocks. Of two equal dates, the greater id ranks later.
     *
     * <p>Foot-gun: the prefix must belong to one application family only. {@code retain("app-", 1)}
     * also undeploys {@code app-tools-v3}.
     *
     * @param prefix start of the ids of the versions of one application, such as {@code billing-}
     * @param keep   how many versions to keep, at least 0
     * @return the ids undeployed, most recent first
     */
    public abstract List<String> retain(String prefix, int keep);

    /// A task whose captured objects and implementation resolve inside this application.
    ///
    /// @param <R> result type returned to the caller
    /// @param task serializable task with the code and inputs needed on a member
    /// @param application identifier of the deployed application
    /// @return a task bound to the deployment's class loader
    public abstract <R> Mandatum<R> task(String application, Mandatum<R> task);

    /// An entry processor whose captured objects and implementation resolve inside this application, on
    /// the key's primary: for [LegioMap#executeOnKey] and its variants.
    ///
    /// @param <K> key type of the input map
    /// @param <V> value type of the input map
    /// @param <R> result type returned to the caller
    /// @param processor entry operation whose classes belong to the deployment
    /// @param application identifier of the deployed application
    /// @return an entry processor bound to the deployment's class loader
    public abstract <K, V, R> EntryProcessor<K, V, R> processor(String application, EntryProcessor<K, V, R> processor);

    /// A partition mapper whose captured objects and implementation resolve inside this application, on
    /// each partition's primary: for [ClusterExecutor#aggregate]. The map's values are read with the
    /// application's classes too, so a value class can come with it.
    ///
    /// @param <K> key type of the input map
    /// @param <V> value type of the input map
    /// @param <R> result type returned to the caller
    /// @param mapper function producing a partial result from each partition
    /// @param application identifier of the deployed application
    /// @return a partition mapper bound to the deployment's class loader
    public abstract <K, V, R> PartitionMapper<K, V, R> mapper(String application, PartitionMapper<K, V, R> mapper);

    /// Invoke a public no-argument Mandatum implementation by name.
    ///
    /// @param application identifier of the deployed application
    /// @param className binary name of the task class to instantiate
    /// @return a task bound to the deployment's class loader
    public abstract Mandatum<Object> task(String application, String className);

    /** The classes of a deployed application, read from the cluster on first use. */
    public abstract Classes classes(String application);

    /** Runs code with an application's classes as the thread's context class loader. */
    public interface Classes {
        /** The application's id; {@code null} for code outside any application. */
        String application();

        <T> T run(java.util.concurrent.Callable<T> action) throws Exception;

        /** {@link #run} for code that throws no checked exception. */
        default <T> T get(java.util.function.Supplier<T> action) {
            try {
                return run(action::get);
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new LegioException("Unexpected " + e, e);
            }
        }
    }

    /** The classes of code outside any application: leaves the thread's context class loader alone. */
    private static final Classes OWN = new Classes() {
        @Override
        public String application() {
            return null;
        }

        @Override
        public <T> T run(java.util.concurrent.Callable<T> action) throws Exception {
            return action.call();
        }
    };

    /**
     * The classes of the application whose code this thread is running. Take them on the thread that
     * starts an action, to open what comes back on another thread.
     */
    public static Classes current() {
        return Thread.currentThread().getContextClassLoader() instanceof Classes classes ? classes : OWN;
    }

    protected static <K, V, R> EntryProcessor<K, V, R> deployedProcessor(String id, byte[] bytes) {
        return new DeployedProcessor<>(id, bytes);
    }

    /** A processor to resolve in an application's classes; only the primary's runtime opens it. */
    record DeployedProcessor<K, V, R>(String application, byte[] bytes) implements EntryProcessor<K, V, R> {
        @Override
        public R process(Entry<K, V> entry) {
            throw new IllegalStateException("A deployed processor runs on the key's primary");
        }
    }
}
