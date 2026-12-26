package com.relaymq.jms;

import jakarta.jms.ConnectionMetaData;

import java.util.Collections;
import java.util.Enumeration;
import java.util.List;

/** What this provider is, and which of its own properties a message may carry. */
final class RelayMqConnectionMetaData implements ConnectionMetaData {

    static final String PROVIDER_NAME = "RelayMQ";
    static final int PROVIDER_MAJOR = 0;
    static final int PROVIDER_MINOR = 1;

    /** The properties this provider sets on a message; an application must not set these itself. */
    private static final List<String> RESERVED_PROPERTIES =
            List.of(AbstractJmsMessage.PROPERTY_BODY_TYPE);

    @Override
    public String getJMSVersion() {
        return "3.1";
    }

    @Override
    public int getJMSMajorVersion() {
        return 3;
    }

    @Override
    public int getJMSMinorVersion() {
        return 1;
    }

    @Override
    public String getJMSProviderName() {
        return PROVIDER_NAME;
    }

    @Override
    public String getProviderVersion() {
        return PROVIDER_MAJOR + "." + PROVIDER_MINOR;
    }

    @Override
    public int getProviderMajorVersion() {
        return PROVIDER_MAJOR;
    }

    @Override
    public int getProviderMinorVersion() {
        return PROVIDER_MINOR;
    }

    @Override
    public Enumeration<String> getJMSXPropertyNames() {
        return Collections.enumeration(RESERVED_PROPERTIES);
    }
}
