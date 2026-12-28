package dev.schedar.sdk;

/** Optional TLS / mTLS client configuration for the scheduler gRPC endpoint. */
public final class TlsConfig {
    private final String caCertPath;
    private final String clientCertPath;
    private final String clientKeyPath;
    private final String serverName;

    public TlsConfig(String caCertPath, String clientCertPath, String clientKeyPath, String serverName) {
        this.caCertPath = caCertPath;
        this.clientCertPath = clientCertPath;
        this.clientKeyPath = clientKeyPath;
        this.serverName = serverName;
    }

    public String caCertPath() {
        return caCertPath;
    }

    public String clientCertPath() {
        return clientCertPath;
    }

    public String clientKeyPath() {
        return clientKeyPath;
    }

    public String serverName() {
        return serverName;
    }

    public void validate() {
        boolean hasCert = clientCertPath != null && !clientCertPath.isBlank();
        boolean hasKey = clientKeyPath != null && !clientKeyPath.isBlank();
        if (hasCert != hasKey) {
            throw new IllegalArgumentException(
                    "Both clientCertPath and clientKeyPath must be set for mTLS");
        }
    }
}
