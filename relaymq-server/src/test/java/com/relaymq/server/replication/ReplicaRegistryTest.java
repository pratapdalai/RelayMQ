package com.relaymq.server.replication;

import com.relaymq.core.Membership;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The two questions a leader asks about its replicas, asked directly.
 *
 * <p>Both are asked through the cluster twice over in {@code ClusterMembershipTest}, and that is not
 * enough: they back each other up. A write goes through {@link ReplicaRegistry#acceptingWrites}
 * before it is attempted and {@link ReplicaRegistry#isReplicated} after it is written, so a cluster
 * test that watches a write be refused cannot say which of the two refused it -- and a mutation
 * campaign found exactly that, surviving twice because each check covered for the other. They are
 * separate properties and are asserted separately here.
 *
 * <p>What makes them worth asserting at all is the difference between counting replicas and counting
 * <em>which</em> replicas. A cluster founded at three is configured to want one replica per write,
 * because one replica and the leader are a majority of three. Grown to four, a majority is three
 * brokers, and the number it was configured with has no way to notice.
 */
class ReplicaRegistryTest {

    private static final long LEASE_MILLIS = 60_000;

    private static Membership.Member broker(String id, int port) {
        return new Membership.Member(id, "127.0.0.1", port);
    }

    private static final Membership THREE = Membership.of(List.of(
            broker("broker-1", 7001), broker("broker-2", 7002), broker("broker-3", 7003)));

    private static final Membership FOUR = THREE.with(broker("broker-4", 7004));

    /** A registry configured the way a cluster of three configures one: one replica per write. */
    private static ReplicaRegistry registryOfThree() {
        ReplicaRegistry registry = new ReplicaRegistry(1, LEASE_MILLIS);
        registry.useMembership(THREE, "broker-1");
        return registry;
    }

    @Test
    @DisplayName("a write needs a majority of the cluster, not the number the cluster started with")
    void aWriteNeedsAMajorityRatherThanACount() {
        ReplicaRegistry registry = registryOfThree();
        registry.recordFetch("broker-2", 10);

        assertTrue(registry.isReplicated(10),
                "the leader and broker-2 are two of three, which is a majority");

        // The cluster grows. Nothing about the replicas changed, and the number this registry was
        // built with is still satisfied -- one replica holds the write -- but two of four is half,
        // and a write a successor elected by the other half would never see must not be
        // acknowledged.
        registry.useMembership(FOUR, "broker-1");
        assertFalse(registry.isReplicated(10),
                "two of four is not a majority of four, however many replicas were asked for");

        registry.recordFetch("broker-3", 10);
        assertTrue(registry.isReplicated(10), "three of four is");
    }

    @Test
    @DisplayName("a replica that is turned away is forgotten, and why is remembered until it is served")
    void aRefusedReplicaIsNotInContact() {
        ReplicaRegistry registry = registryOfThree();
        registry.recordFetch("broker-2", 10);
        assertTrue(registry.acceptingWrites());

        assertTrue(registry.refuse("broker-2", "reads an older format"), "news the first time");
        assertFalse(registry.refuse("broker-2", "reads an older format"), "and not the second");
        assertEquals(0, registry.inContact());
        assertEquals(-1, registry.positionOf("broker-2"));
        assertFalse(registry.acceptingWrites());
        assertEquals("reads an older format", registry.refusalOf("broker-2"));

        registry.recordFetch("broker-2", 10);
        assertNull(registry.refusalOf("broker-2"));
        assertEquals(1, registry.inContact());
    }

    @Test
    @DisplayName("a leader stops accepting writes when its contacts are no longer a majority")
    void aLeaderStopsAcceptingWritesWithoutAMajorityInContact() {
        ReplicaRegistry registry = registryOfThree();
        registry.recordFetch("broker-2", 10);
        assertTrue(registry.acceptingWrites(), "the leader and one replica are a majority of three");

        registry.useMembership(FOUR, "broker-1");
        assertFalse(registry.acceptingWrites(),
                "two of four is half, and a leader that went on accepting here would be accepting "
                        + "work that a successor elected by the other half would never see");

        registry.recordFetch("broker-4", 10);
        assertTrue(registry.acceptingWrites(), "three of four is a majority");
    }

    @Test
    @DisplayName("the leader counts itself")
    void theLeaderCountsItself() {
        // Without this a cluster of three would need both its replicas, which is not a majority of
        // three but all of it -- so one ordinary failure would stop the cluster writing.
        ReplicaRegistry registry = registryOfThree();
        registry.recordFetch("broker-2", 10);
        assertTrue(registry.isReplicated(10));
        assertTrue(registry.acceptingWrites());
    }

    @Test
    @DisplayName("during a change a write must reach a majority of both lists")
    void duringAChangeAWriteMustReachBothMajorities() {
        ReplicaRegistry registry = registryOfThree();
        registry.useMembership(THREE.jointWith(FOUR), "broker-1");

        registry.recordFetch("broker-2", 10);
        assertFalse(registry.isReplicated(10),
                "the leader and broker-2 are a majority of the old three and half of the new four");

        registry.recordFetch("broker-4", 10);
        assertTrue(registry.isReplicated(10),
                "three of the new four, and two of the old three, so both lists agree");
    }

    @Test
    @DisplayName("a change that shrinks the cluster releases a write that was one replica short")
    void shrinkingReleasesAWriteThatWasOneReplicaShort() {
        // Why a membership change re-examines the waiting writes rather than leaving them. A cluster
        // of four with two brokers gone has writes waiting for a majority that no longer exists; the
        // operator removes the two, and those writes are satisfied by the change itself.
        ReplicaRegistry registry = new ReplicaRegistry(1, LEASE_MILLIS);
        registry.useMembership(FOUR, "broker-1");
        registry.recordFetch("broker-2", 10);
        assertFalse(registry.isReplicated(10));

        boolean[] released = {false};
        Runnable onReplicated = () -> released[0] = true;
        registry.awaitReplication(10, onReplicated, () -> { });
        assertFalse(released[0]);

        registry.useMembership(Membership.of(List.of(
                broker("broker-1", 7001), broker("broker-2", 7002))), "broker-1");
        assertTrue(released[0],
                "a write left waiting for a majority the cluster no longer has is a write that "
                        + "never answers");
        assertTrue(registry.isReplicated(10));
    }

    @Test
    @DisplayName("no write goes on waiting once the leadership it was made in is over")
    void aLostLeadershipAbandonsItsWrites() {
        ReplicaRegistry registry = new ReplicaRegistry(1, LEASE_MILLIS);
        registry.recordFetch("replica-a", 5);
        List<String> heard = new java.util.ArrayList<>();
        registry.awaitReplication(10, () -> heard.add("replicated"), () -> heard.add("abandoned"));

        registry.leadershipLost();
        assertEquals(List.of("abandoned"), heard);
        assertEquals(0, registry.waitingWrites());
        assertEquals(-1, registry.positionOf("replica-a"), "and what it had counted is not counted");

        // The same number again, under a later leadership, for a record that is something else.
        registry.recordFetch("replica-a", 11);
        assertEquals(List.of("abandoned"), heard, "told once, and not told it had succeeded");

        registry.awaitReplication(20, () -> heard.add("replicated"), () -> heard.add("abandoned"));
        registry.forgetAll();
        assertEquals(List.of("abandoned", "abandoned"), heard, "a new leadership starts with none");
    }

    @Test
    @DisplayName("with no membership it falls back to counting, which is what a fixed pair does")
    void withNoMembershipItCounts() {
        // A fixed-role leader and follower have no cluster list and no election, so there is no
        // majority for a count to have to agree with. The count is the whole rule there, and was the
        // whole rule everywhere before this milestone.
        ReplicaRegistry registry = new ReplicaRegistry(2, LEASE_MILLIS);
        assertFalse(registry.acceptingWrites());
        registry.recordFetch("replica-a", 10);
        assertFalse(registry.isReplicated(10), "one replica, two asked for");
        registry.recordFetch("replica-b", 10);
        assertTrue(registry.isReplicated(10));
        assertTrue(registry.acceptingWrites());
    }

    @Test
    @DisplayName("whether a write waits at all follows the membership, whatever was configured")
    void whetherAWriteWaitsFollowsTheMembership() {
        // Configured with nobody to wait for: a cluster founded with one broker, or one that joined.
        ReplicaRegistry registry = new ReplicaRegistry(0, LEASE_MILLIS);
        assertFalse(registry.needsReplicas(), "a broker on its own");

        Membership one = Membership.of(List.of(broker("broker-1", 7001)));
        registry.useMembership(one, "broker-1");
        assertFalse(registry.needsReplicas(), "a cluster of one is a majority by itself");
        assertEquals(0, registry.minimumReplicas());

        Membership two = one.with(broker("broker-2", 7002));
        registry.useMembership(one.jointWith(two), "broker-1");
        assertTrue(registry.needsReplicas(), "from the moment that the change begins");
        registry.useMembership(two, "broker-1");
        assertTrue(registry.needsReplicas());
        assertEquals(1, registry.minimumReplicas());
        registry.useMembership(FOUR, "broker-1");
        assertEquals(2, registry.minimumReplicas(), "three of four");

        registry.useMembership(one, "broker-1");
        assertFalse(registry.needsReplicas(), "and it stops when the others have been removed");
    }

    @Test
    @DisplayName("a cluster of one that this broker has left is not a majority of this broker")
    void aClusterThisBrokerHasLeftNeedsItsMember() {
        ReplicaRegistry registry = new ReplicaRegistry(0, LEASE_MILLIS);
        registry.useMembership(Membership.of(List.of(broker("broker-2", 7002))), "broker-1");
        assertTrue(registry.needsReplicas());
    }

    @Test
    @DisplayName("with no membership it is the number that was configured")
    void withoutAMembershipItIsTheConfiguredNumber() {
        ReplicaRegistry registry = new ReplicaRegistry(2, LEASE_MILLIS);
        assertTrue(registry.needsReplicas());
        assertEquals(2, registry.minimumReplicas());
    }
}
