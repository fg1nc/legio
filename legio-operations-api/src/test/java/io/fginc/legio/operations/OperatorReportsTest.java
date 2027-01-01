package io.fginc.legio.operations;

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import org.junit.jupiter.api.Test;

class OperatorReportsTest {
    @Test
    void aProviderWithoutHeapControlCannotSilentlyRestartWithTheOldHeap() {
        var reports = (OperatorReports) Proxy.newProxyInstance(
                OperatorReports.class.getClassLoader(),
                new Class<?>[] {OperatorReports.class},
                (proxy, method, args) -> InvocationHandler.invokeDefault(proxy, method, args));
        assertThrows(
                UnsupportedOperationException.class,
                () -> reports.restart("node@1", "512m", OperatorReports.Format.TEXT));
    }
}
