package com.nutanix.securedata.sdk.api;

import java.time.Duration;
import java.util.Objects;

public final class VDiskClientConfig {
    private final String host;
    private final int port;
    private final Duration requestTimeout;
    private final boolean useTls;
    private final String caCertPath;
    private final String clientCertPath;
    private final String clientKeyPath;
    private final String serverNameOverride;
    private final String authToken;
    private final boolean skipVerifyTls;

    private VDiskClientConfig(Builder builder) {
        this.host = Objects.requireNonNull(builder.host, "host is required");
        this.port = builder.port;
        this.requestTimeout = Objects.requireNonNull(builder.requestTimeout, "requestTimeout is required");
        this.useTls = builder.useTls;
        this.caCertPath = builder.caCertPath;
        this.clientCertPath = builder.clientCertPath;
        this.clientKeyPath = builder.clientKeyPath;
        this.serverNameOverride = builder.serverNameOverride;
        this.authToken = builder.authToken;
        this.skipVerifyTls = builder.skipVerifyTls;
        if ((this.clientCertPath == null) != (this.clientKeyPath == null)) {
            throw new IllegalArgumentException(
                    "clientCertPath and clientKeyPath must be provided together for mTLS");
        }
    }

    public String host() {
        return host;
    }

    public int port() {
        return port;
    }

    public Duration requestTimeout() {
        return requestTimeout;
    }

    public boolean useTls() {
        return useTls;
    }

    /** PEM file of trusted CA(s) used to verify the server certificate. */
    public String caCertPath() {
        return caCertPath;
    }

    /** PEM client certificate for mTLS (optional; pair with clientKeyPath). */
    public String clientCertPath() {
        return clientCertPath;
    }

    /** PEM client private key for mTLS (optional; pair with clientCertPath). */
    public String clientKeyPath() {
        return clientKeyPath;
    }

    /**
     * Overrides the TLS authority/SNI used for hostname verification. Needed
     * when connecting by IP or through a tunnel where the host does not match
     * the server certificate's SAN.
     */
    public String serverNameOverride() {
        return serverNameOverride;
    }

    /** Optional bearer token sent as the "authorization" metadata header. */
    public String authToken() {
        return authToken;
    }

    /**
     * Disables server certificate verification when true.
     * Use only in development/test environments.
     */
    public boolean skipVerifyTls() {
        return skipVerifyTls;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private String host;
        private int port = 50051;
        private Duration requestTimeout = Duration.ofSeconds(60);
        private boolean useTls;
        private String caCertPath;
        private String clientCertPath;
        private String clientKeyPath;
        private String serverNameOverride;
        private String authToken;
        private boolean skipVerifyTls;

        public Builder host(String host) {
            this.host = host;
            return this;
        }

        public Builder port(int port) {
            this.port = port;
            return this;
        }

        public Builder requestTimeout(Duration requestTimeout) {
            this.requestTimeout = requestTimeout;
            return this;
        }

        public Builder useTls(boolean useTls) {
            this.useTls = useTls;
            return this;
        }

        public Builder caCertPath(String caCertPath) {
            this.caCertPath = caCertPath;
            return this;
        }

        public Builder clientCertPath(String clientCertPath) {
            this.clientCertPath = clientCertPath;
            return this;
        }

        public Builder clientKeyPath(String clientKeyPath) {
            this.clientKeyPath = clientKeyPath;
            return this;
        }

        public Builder serverNameOverride(String serverNameOverride) {
            this.serverNameOverride = serverNameOverride;
            return this;
        }

        public Builder authToken(String authToken) {
            this.authToken = authToken;
            return this;
        }

        public Builder skipVerifyTls(boolean skipVerifyTls) {
            this.skipVerifyTls = skipVerifyTls;
            return this;
        }

        public VDiskClientConfig build() {
            return new VDiskClientConfig(this);
        }
    }
}
