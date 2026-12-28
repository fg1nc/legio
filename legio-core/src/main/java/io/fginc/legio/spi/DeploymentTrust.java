package io.fginc.legio.spi;

/// Trusted deployment providers identify the exact class of their private bundle loader.
/// Ordinary context class loaders do not grant any deserialization rights.
public interface DeploymentTrust {
    Class<? extends ClassLoader> loaderType();
}
