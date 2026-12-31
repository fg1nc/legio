package io.fginc.legio.workflow;

import static io.fginc.legio.workflow.Definition.refused;

import io.fginc.legio.MemberContext;
import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.workflow.Workflow.Kind;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.SequencedMap;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TreeSet;

/// Reads and checks the records given as tasks, before they are serialized and after.
final class Tasks {
    private Tasks() {}

    /// @param task the record, serialized
    /// @param dependsOn names of the outputs it reads
    /// @param output what it gives, or null for an export
    record Checked(byte[] task, List<String> dependsOn, Types.Entry output) {}

    /// Checks a task and copies its parameters.
    ///
    /// @param outputs types of the inputs and steps already declared
    static Checked encode(
            Workflow.Builder owner, String step, Kind kind, Object task, Map<String, Types.Entry> outputs) {
        Definition.checkedName(step);
        requireRecord(step, kind, task);
        Set<Output<?, ?>> handles = identities();
        byte[] bytes;
        try {
            bytes = write(task, handles);
        } catch (IOException | RuntimeException failure) {
            var refusal = refused(
                    step,
                    failure instanceof IOException
                            ? "has parameters that are not serializable (" + failure.getMessage()
                                    + "): make them Serializable, or mark the field transient"
                            : "has unusable parameters: " + failure.getMessage());
            refusal.initCause(failure);
            throw refusal;
        }
        for (var handle : handles) {
            if (handle.owner() != owner) {
                throw refused(
                        step,
                        "reads '" + handle.name() + "' of another workflow: declare it with this builder and use"
                                + " the handle it returns");
            }
        }
        return new Checked(bytes, dependencies(step, task, handles, outputs), output(step, kind, task.getClass()));
    }

    /// Checks the task of a decoded step.
    ///
    /// @return what it gives, or null for an export
    static Types.Entry verify(
            MemberContext member, ClassLoader classes, Definition.Task step, Map<String, Types.Entry> outputs) {
        Set<Output<?, ?>> handles = identities();
        var task = read(member, classes, step, handles);
        requireRecord(step.name(), step.kind(), task);
        var read = dependencies(step.name(), task, handles, outputs);
        if (!read.equals(step.dependsOn())) {
            throw refused(
                    step.name(),
                    "declares that it depends on " + step.dependsOn() + " but its task reads " + read
                            + ": build the workflow again");
        }
        return output(step.name(), step.kind(), task.getClass());
    }

    /// Reads the task of a step already verified.
    static Object read(MemberContext member, ClassLoader classes, Definition.Task step) {
        return read(member, classes, step, identities());
    }

    private static Object read(
            MemberContext member, ClassLoader classes, Definition.Task step, Set<Output<?, ?>> handles) {
        var thread = Thread.currentThread();
        var previous = thread.getContextClassLoader();
        thread.setContextClassLoader(classes);
        try {
            return member.decodeTask(step.task(), object -> {
                if (object != null) requireVisible(object.getClass(), classes);
                requireInside(object);
                if (object instanceof Output<?, ?> handle) handles.add(handle);
                return object;
            });
        } catch (IOException | ClassNotFoundException | RuntimeException | LinkageError failure) {
            var refusal = refused(step.name(), "has a task that cannot be read: " + failure.getMessage());
            refusal.initCause(failure);
            throw refusal;
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    /// Refuses a class of the member that the frozen code does not hold. A hidden class cannot be looked up:
    /// the class that defined it is checked on the way.
    private static void requireVisible(Class<?> type, ClassLoader classes) {
        while (type.isArray()) type = type.getComponentType();
        if (type.isPrimitive() || type.isHidden()) return;
        try {
            if (Class.forName(type.getName(), false, classes) == type) return;
        } catch (ClassNotFoundException absent) {
            // refused below
        }
        throw new IllegalArgumentException(type.getName() + " is not in the frozen code: add its JAR");
    }

    /// Refuses what reads or writes outside the cluster: the definition of a workflow is kept on disk, and
    /// these objects often hold the address and the password they use.
    private static void requireInside(Object object) {
        if (!(object instanceof DataSource || object instanceof DataSink)) return;
        throw new IllegalArgumentException("a " + object.getClass().getName()
                + " would be kept on disk with its credentials: load the data in a map before the workflow, freeze"
                + " it and read it as an input. To write rows elsewhere, declare an export: it only names a"
                + " destination of the members");
    }

    private static Class<?> contract(Kind kind) {
        return switch (kind) {
            case BATCH -> BatchTask.class;
            case DATASET -> DatasetTask.class;
            case EXPORT -> ExportTask.class;
            case INPUT -> throw new AssertionError(kind);
        };
    }

    private static void requireRecord(String step, Kind kind, Object task) {
        var contract = contract(kind);
        if (task != null && task.getClass().isRecord() && !task.getClass().isHidden() && contract.isInstance(task))
            return;
        throw refused(
                step,
                "has " + (task == null ? "no task" : "a " + task.getClass().getName() + " as task")
                        + ". A lambda or an ordinary class does not say which steps it reads: declare a named record"
                        + " implementing " + contract.getSimpleName());
    }

    private static Types.Entry output(String step, Kind kind, Class<?> task) {
        if (kind == Kind.EXPORT) return null;
        var types = Types.arguments(task, contract(kind));
        if (types.contains(null)) {
            throw refused(
                    step,
                    "does not say what it returns: make " + task.getName() + " implement "
                            + contract(kind).getSimpleName() + " with actual types, without a type variable");
        }
        return kind == Kind.BATCH
                ? new Types.Entry(Long.class.getName(), types.getFirst())
                : new Types.Entry(types.getFirst(), types.getLast());
    }

    /// Checks each [Output] component against what its producer gives.
    ///
    /// @param handles every handle the task holds, components or not
    /// @return names of the producers, sorted
    private static List<String> dependencies(
            String step, Object task, Set<Output<?, ?>> handles, Map<String, Types.Entry> outputs) {
        var names = new TreeSet<String>();
        Set<Output<?, ?>> declared = identities();
        for (var component : task.getClass().getRecordComponents()) {
            var type = component.getGenericType();
            var element = element(component);
            if (component.getType() != Output.class && element == null) continue;
            Object value = read(step, component, task);
            var given = element == null || value == null ? Collections.singletonList(value) : (List<?>) value;
            for (var one : given) {
                if (!(one instanceof Output<?, ?> handle)) {
                    throw refused(step, "has no output in component '" + component.getName() + "': give it a handle");
                }
                declared.add(handle);
                requireType(step, component, element == null ? type : element, handle, outputs);
                names.add(handle.name());
            }
        }
        for (var handle : handles) {
            if (declared.contains(handle)) continue;
            throw refused(
                    step,
                    "holds '" + handle.name() + "' outside its Output components, where no dependency is seen: give"
                            + " it a component of its own, declared as Output<K, V> or List<Output<K, V>>");
        }
        return List.copyOf(names);
    }

    /// {@return `Output<K, V>` for a component declared `List<Output<K, V>>`, or null}
    private static Type element(RecordComponent component) {
        return component.getType() == List.class
                        && component.getGenericType() instanceof ParameterizedType list
                        && list.getActualTypeArguments()[0] instanceof ParameterizedType element
                        && element.getRawType() == Output.class
                ? element
                : null;
    }

    private static void requireType(
            String step, RecordComponent component, Type type, Output<?, ?> handle, Map<String, Types.Entry> outputs) {
        var given = outputs.get(handle.name());
        if (given == null) throw Definition.unknown(step, handle.name());
        var types = Types.arguments(type, Output.class);
        if (types.contains(null)) {
            throw refused(
                    step,
                    "does not say what it reads in component '" + component.getName() + "': declare it as " + given);
        }
        var expected = new Types.Entry(types.getFirst(), types.getLast());
        if (!expected.equals(given)) {
            throw refused(
                    step,
                    "expects " + expected + " in component '" + component.getName() + "' but '" + handle.name()
                            + "' gives " + given + ": declare the type it gives, or read another step");
        }
    }

    private static Object read(String step, RecordComponent component, Object task) {
        var accessor = component.getAccessor();
        if (!accessor.trySetAccessible()) {
            throw refused(
                    step,
                    "hides its components: open package " + task.getClass().getPackageName()
                            + " to the module io.fginc.legio.workflow");
        }
        try {
            return accessor.invoke(task);
        } catch (IllegalAccessException impossible) {
            throw new AssertionError(impossible);
        } catch (InvocationTargetException failure) {
            throw refused(step, "fails to give component '" + component.getName() + "': " + failure.getCause());
        }
    }

    private static <T> Set<T> identities() {
        return Collections.newSetFromMap(new IdentityHashMap<>());
    }

    // --- serialization

    /// Parameters that would not give the same bytes in another JVM.
    private static IllegalArgumentException unstable(Object unordered) {
        return new IllegalArgumentException("a " + unordered.getClass().getName()
                + ", whose order may change from one JVM to another, so that the same request would look different."
                + " Use a List, a TreeSet, a TreeMap or their Linked variants");
    }

    /// Java serialization of a task, the same in every JVM for equal parameters. Ordinary serialization is
    /// not: it writes equal strings once or twice depending on whether they are one object.
    ///
    /// @param handles receives every handle the task holds
    private static byte[] write(Object task, Set<Output<?, ?>> handles) throws IOException {
        requireOrdered(task, identities());
        var bytes = new ByteArrayOutputStream();
        try (var out = new Parameters(bytes, task, handles)) {
            out.writeObject(task);
        }
        return bytes.toByteArray();
    }

    private static final class Parameters extends ObjectOutputStream {
        private final Object task;
        private final Set<Output<?, ?>> handles;
        private final Map<Object, Object> values = new HashMap<>();
        private boolean started;

        Parameters(OutputStream out, Object task, Set<Output<?, ?>> handles) throws IOException {
            super(out);
            this.task = task;
            this.handles = handles;
            enableReplaceObject(true);
        }

        @Override
        protected Object replaceObject(Object object) {
            if (!started && object != task) {
                throw new IllegalArgumentException(
                        "it replaces itself by a " + object.getClass().getName());
            }
            started = true;
            if (object instanceof Output<?, ?> handle) handles.add(handle);
            requireInside(object);
            if (unordered(object)) throw unstable(object);
            boolean value = object instanceof String
                    || object instanceof Number
                            && object.getClass().getPackageName().equals("java.lang");
            return value ? values.computeIfAbsent(object, first -> first) : object;
        }
    }

    /// Follows records and collections. The stream only shows the replacement of an immutable set, and
    /// [Parameters] sees the sets that other classes hold.
    private static void requireOrdered(Object value, Set<Object> seen) {
        if (value == null
                || !(value instanceof Record
                        || value instanceof Collection
                        || value instanceof Map
                        || value instanceof Object[])
                || !seen.add(value)) return;
        if (unordered(value)) throw unstable(value);
        switch (value) {
            case Collection<?> elements -> elements.forEach(element -> requireOrdered(element, seen));
            case Object[] elements -> Arrays.asList(elements).forEach(element -> requireOrdered(element, seen));
            case Map<?, ?> entries ->
                entries.forEach((key, element) -> {
                    requireOrdered(key, seen);
                    requireOrdered(element, seen);
                });
            default -> {
                for (var component : value.getClass().getRecordComponents()) {
                    if (component.getType().isPrimitive()
                            || !component.getAccessor().trySetAccessible()) continue;
                    try {
                        requireOrdered(component.getAccessor().invoke(value), seen);
                    } catch (ReflectiveOperationException unreadable) {
                        // serialization reads the field, not the accessor
                    }
                }
            }
        }
    }

    private static boolean unordered(Object value) {
        return switch (value) {
            case Set<?> set -> set.size() > 1 && !(set instanceof SequencedSet || set instanceof EnumSet);
            case Map<?, ?> map -> map.size() > 1 && !(map instanceof SequencedMap || map instanceof EnumMap);
            default -> false;
        };
    }
}
