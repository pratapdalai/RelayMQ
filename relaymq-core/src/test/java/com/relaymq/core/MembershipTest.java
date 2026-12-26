package com.relaymq.core;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The arithmetic a membership change rests on.
 *
 * <p>Almost every test here is about {@link Membership#isDecidedBy}, because that one method is the
 * difference between a cluster that can change its membership safely and one that can elect two
 * leaders while doing it. The interesting cases are all in the joint configuration: a set of brokers
 * that is a majority of one list and not the other must decide <em>nothing</em>, and the way to get
 * that wrong is to count how many said yes instead of which.
 */
class MembershipTest {

    private static Membership.Member broker(String id) {
        return new Membership.Member(id, "127.0.0.1", 7000 + id.hashCode() % 1000 + 1000);
    }

    private static Membership of(String... ids) {
        return Membership.of(List.of(ids).stream().map(MembershipTest::broker).toList());
    }

    // ----------------------------------------------------------------------------------------
    // A settled configuration
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a majority of three is two")
    void aMajorityOfThreeIsTwo() {
        Membership three = of("a", "b", "c");
        assertEquals(2, three.quorum());
        assertFalse(three.isDecidedBy(Set.of("a")));
        assertTrue(three.isDecidedBy(Set.of("a", "b")));
        assertTrue(three.isDecidedBy(Set.of("a", "b", "c")));
    }

    @Test
    @DisplayName("a majority of four is three, which is why four is a poor size")
    void aMajorityOfFourIsThree() {
        Membership four = of("a", "b", "c", "d");
        assertEquals(3, four.quorum());
        assertFalse(four.isDecidedBy(Set.of("a", "b")),
                "two of four is half, and half decides nothing -- the other half can decide the "
                        + "opposite");
        assertTrue(four.isDecidedBy(Set.of("a", "b", "c")));
    }

    @Test
    @DisplayName("votes from brokers that are not members are ignored, not counted")
    void votesFromOutsidersAreIgnored() {
        Membership three = of("a", "b", "c");
        assertFalse(three.isDecidedBy(Set.of("a", "x", "y", "z")),
                "a leader counts replica positions without asking whether each replica is still a "
                        + "member; a broker that has been removed must not be able to make up a "
                        + "majority by continuing to fetch");
    }

    @Test
    @DisplayName("a broker with no cluster decides everything by itself")
    void aBrokerWithNoClusterDecidesAlone() {
        assertTrue(Membership.NONE.isDecidedBy(Set.of()),
                "which is what a standalone broker has always done, and is why the question of "
                        + "whether a broker may stand for election is asked elsewhere");
        assertTrue(Membership.NONE.isEmpty());
    }

    // ----------------------------------------------------------------------------------------
    // The joint configuration, which is the whole point
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("a joint configuration needs a majority of both lists")
    void aJointConfigurationNeedsBothMajorities() {
        Membership joint = of("a", "b", "c").jointWith(of("a", "b", "c", "d", "e"));
        assertTrue(joint.isJoint());

        assertFalse(joint.isDecidedBy(Set.of("a", "b")),
                "two is a majority of the old three but not of the new five");
        assertFalse(joint.isDecidedBy(Set.of("c", "d", "e")),
                "three is a majority of the new five but only one of the old three");
        assertTrue(joint.isDecidedBy(Set.of("a", "b", "c")),
                "a majority of both");
        assertTrue(joint.isDecidedBy(Set.of("a", "b", "d")),
                "two of the old three and three of the new five");
    }

    @Test
    @DisplayName("the two disjoint majorities that make a single-step change unsafe")
    void theTwoDisjointMajoritiesASingleStepWouldAllow() {
        // The failure joint consensus exists to prevent, written as the arithmetic rather than as
        // prose. Growing three to five in one step leaves some brokers on each list, and these two
        // sets of voters share nobody: under the old list {a,b} carries, under the new one {c,d,e}
        // carries, so two candidates could each be elected in the same epoch.
        Membership old = of("a", "b", "c");
        Membership grown = of("a", "b", "c", "d", "e");
        assertTrue(old.isDecidedBy(Set.of("a", "b")));
        assertTrue(grown.isDecidedBy(Set.of("c", "d", "e")));

        // Under the joint configuration that a change actually goes through, neither does.
        Membership joint = old.jointWith(grown);
        assertFalse(joint.isDecidedBy(Set.of("a", "b")));
        assertFalse(joint.isDecidedBy(Set.of("c", "d", "e")));
    }

    @Test
    @DisplayName("a departing broker still votes while the change is in flight")
    void aDepartingBrokerStillVotes() {
        Membership joint = of("a", "b", "c").jointWith(of("a", "b"));
        assertTrue(joint.isVoter("c"),
                "its vote is still being counted on the old side of the joint rule, so it is still "
                        + "a voter; a broker told to stop voting before the change committed would "
                        + "be a broker the old majority can no longer reach");
        assertEquals(Set.of("a", "b", "c"), joint.voterIds());
        assertTrue(joint.isDecidedBy(Set.of("a", "b")),
                "two of three and two of two: a majority of both");
    }

    @Test
    @DisplayName("shrinking to two needs both of them while the change is in flight")
    void shrinkingToTwoNeedsBoth() {
        Membership joint = of("a", "b", "c").jointWith(of("a", "b"));
        assertFalse(joint.isDecidedBy(Set.of("a", "c")),
                "a and c are a majority of the old three but only half of the new two");
        assertEquals(2, joint.quorum(), "the larger of the two majorities, reported for operators");
    }

    @Test
    @DisplayName("the union of both lists counts each broker once")
    void theUnionCountsEachBrokerOnce() {
        Membership joint = of("a", "b", "c").jointWith(of("b", "c", "d"));
        assertEquals(List.of("b", "c", "d", "a"),
                joint.voters().stream().map(Membership.Member::id).toList(),
                "the destination first and then whoever is only in the list being left behind");
    }

    // ----------------------------------------------------------------------------------------
    // What it refuses
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("two brokers sharing an id are refused")
    void twoBrokersSharingAnIdAreRefused() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> Membership.of(List.of(broker("a"), broker("a"))));
        assertTrue(e.getMessage().contains("twice"), e.getMessage());
    }

    @Test
    @DisplayName("a joint configuration going nowhere is refused")
    void aJointConfigurationGoingNowhereIsRefused() {
        assertThrows(IllegalArgumentException.class,
                () -> new Membership(List.of(), List.of(broker("a"), broker("b"))),
                "the second step could never be committed: there would be nobody left to commit it");
    }

    @Test
    @DisplayName("a second change is refused while one is in flight")
    void aSecondChangeIsRefusedWhileOneIsInFlight() {
        Membership joint = of("a", "b", "c").jointWith(of("a", "b", "c", "d"));
        assertThrows(IllegalStateException.class, () -> joint.jointWith(of("a", "b")),
                "a change computed against a membership that is itself half replaced is a change "
                        + "nobody can reason about");
    }

    @Test
    @DisplayName("a member needs a name and a usable port")
    void aMemberNeedsANameAndAPort() {
        assertThrows(IllegalArgumentException.class, () -> new Membership.Member(" ", "h", 1));
        assertThrows(IllegalArgumentException.class, () -> new Membership.Member("a", "h", 0));
        assertThrows(IllegalArgumentException.class, () -> new Membership.Member("a", "h", 65536));
    }

    // ----------------------------------------------------------------------------------------
    // Building the destination of a change
    // ----------------------------------------------------------------------------------------

    @Test
    @DisplayName("adding and removing build a settled destination, never a joint one")
    void addingAndRemovingBuildSettledDestinations() {
        Membership three = of("a", "b", "c");
        assertFalse(three.with(broker("d")).isJoint());
        assertFalse(three.without("c").isJoint());
        assertEquals(4, three.with(broker("d")).current().size());
        assertEquals(2, three.without("c").current().size());
        assertEquals(3, three.current().size(), "the original is untouched");
    }

    @Test
    @DisplayName("adding a broker that is already there replaces its address")
    void addingAnExistingBrokerReplacesItsAddress() {
        Membership three = of("a", "b", "c");
        Membership moved = three.with(new Membership.Member("b", "10.0.0.9", 9999));
        assertEquals(3, moved.current().size(), "still three brokers, not four");
        assertEquals("10.0.0.9", moved.find("b").host(),
                "which is how a broker that moved to a new address is told to the cluster");
    }

    @Test
    @DisplayName("removing a broker that is not there changes nothing")
    void removingAnAbsentBrokerChangesNothing() {
        Membership three = of("a", "b", "c");
        assertEquals(three, three.without("z"));
    }
}
