package com.relaymq.server;

import com.relaymq.core.QueueManager;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.VersionRange;
import com.relaymq.server.security.AccessPolicy;
import com.relaymq.server.security.Permission;
import com.relaymq.server.security.Principal;
import com.relaymq.server.security.SecurityConfig;

import java.util.List;
import java.util.Set;

/** Lets a test outside this package run a broker that speaks what another release does. */
public final class TestBrokers {

    private TestBrokers() {
    }

    /**
     * Security that lets anybody in and to everything, and says it is security.
     *
     * <p>A broker refuses to replicate with none, and rightly. For tests about what replicas are
     * sent, where who they are is somebody else's subject.
     */
    static SecurityConfig lettingAnybodyReplicate() {
        return new SecurityConfig(credentials -> new Principal("tester", Set.of("tester")),
                AccessPolicy.of(List.of(
                        AccessPolicy.rule("tester", "*", Permission.values()),
                        AccessPolicy.rule("tester", Protocol.BROKER_TARGET, Permission.values()))),
                null, true);
    }

    public static RelayMqServer speaking(VersionRange versions, QueueManager manager,
                                         ServerConfig config) throws Exception {
        return RelayMqServer.start(manager, config, versions);
    }
}
