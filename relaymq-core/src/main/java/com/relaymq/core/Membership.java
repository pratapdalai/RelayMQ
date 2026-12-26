package com.relaymq.core;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Which brokers are in the cluster, and therefore what a majority is.
 *
 * <h2>Why this is a value and not a setting</h2>
 *
 * <p>Every milestone before this one read the membership out of the configuration file, which meant
 * changing it was a restart of the whole cluster: each broker has to compute the same majority as
 * every other, and two brokers reading different lists is two brokers that disagree about whether a
 * vote was won. A configuration file gives no way to move all of them at once, so the only safe way
 * to edit one was to stop them all.
 *
 * <p>The membership is therefore a record in the log, like everything else that has to be agreed on.
 * It is replicated by the same mechanism, ordered against the writes around it by the same
 * sequence numbers, and recovered by the same replay. What makes it different from the records
 * either side of it is that it changes the rule by which records are agreed — which is why changing
 * it takes two steps rather than one.
 *
 * <h2>The two steps, and why one will not do</h2>
 *
 * <p>Suppose a cluster of three becomes a cluster of five in a single step. There is no instant at
 * which every broker learns of it, so for a while some are using the old list and some the new. Two
 * of the old three are a majority of three; three of the new five are a majority of five; and those
 * two sets can be disjoint. Two candidates can each win, in the same epoch, each counting a majority
 * of the list it happens to hold. That is the one failure everything else here rests on not
 * happening.
 *
 * <p>So a change goes through a <b>joint</b> configuration first, in which <em>both</em> lists must
 * agree. While it is in force, a candidate needs a majority of the old list <em>and</em> a majority
 * of the new one, and so does a write; no decision can be taken by one list alone, so no two
 * decisions can contradict each other. Once the joint record is committed — which, by its own rule,
 * means a majority of both lists hold it — the leader writes the new list on its own, and from then
 * on only the new majority is needed. This is Raft's joint consensus, and the reason for using the
 * published version rather than something smaller is that the smaller versions have footnotes.
 *
 * <p>{@link #current} is the list that will remain; {@link #previous} is the one being left behind,
 * and is empty except during a transition. A broker in either list is a voter — a departing broker
 * keeps its vote until the transition finishes, because its vote is still being counted on the other
 * side of the joint rule.
 *
 * @param current  the configuration in force, or the one being moved to while this is joint
 * @param previous the configuration being left behind; empty unless this is a joint configuration
 */
public record Membership(List<Member> current, List<Member> previous) {

    /**
     * One broker in the cluster: the name it is counted by, and where the others reach it.
     *
     * <p>The address travels with the name because a broker being added has to be reachable by every
     * other broker, not just by the one an operator happened to type the command into. A membership
     * that carried names alone would need the addresses distributed some other way, and that other
     * way would be a configuration file — which is what this record exists to stop being load-bearing.
     */
    public record Member(String id, String host, int port) {

        public Member {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(host, "host");
            if (id.isBlank()) {
                throw new IllegalArgumentException("a member needs an id");
            }
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("member " + id + " has no usable port: " + port);
            }
        }

        @Override
        public String toString() {
            return id + "@" + host + ":" + port;
        }
    }

    /** No cluster at all: a broker that leads only itself and counts nobody. */
    public static final Membership NONE = new Membership(List.of(), List.of());

    public Membership {
        current = List.copyOf(current == null ? List.of() : current);
        previous = List.copyOf(previous == null ? List.of() : previous);
        requireDistinct(current, "current");
        requireDistinct(previous, "previous");
        if (current.isEmpty() && !previous.isEmpty()) {
            // A joint configuration whose destination is empty would be a cluster voting itself out
            // of existence, and the second step could never be committed: there would be nobody left
            // to commit it. Removing the last broker is not a membership change, it is a shutdown.
            throw new IllegalArgumentException(
                    "a joint configuration must say what it is moving to; 'current' is empty");
        }
    }

    private static void requireDistinct(List<Member> members, String which) {
        Set<String> seen = new LinkedHashSet<>();
        for (Member member : members) {
            if (!seen.add(member.id())) {
                throw new IllegalArgumentException("'" + which + "' names '" + member.id()
                        + "' twice; two brokers sharing an id are counted as one, so a write could "
                        + "look replicated to two machines having reached one");
            }
        }
    }

    /** A settled configuration: one list, one majority. */
    public static Membership of(List<Member> members) {
        return new Membership(members, List.of());
    }

    /** Whether a change is in flight, so both lists have to agree on everything. */
    public boolean isJoint() {
        return !previous.isEmpty();
    }

    /** Whether this broker has a cluster to take part in at all. */
    public boolean isEmpty() {
        return current.isEmpty() && previous.isEmpty();
    }

    /** Every broker entitled to vote, in either list, each once. */
    public List<Member> voters() {
        if (!isJoint()) {
            return current;
        }
        List<Member> all = new ArrayList<>(current);
        for (Member member : previous) {
            if (member(all, member.id()) == null) {
                all.add(member);
            }
        }
        return List.copyOf(all);
    }

    public Set<String> voterIds() {
        Set<String> ids = new LinkedHashSet<>();
        for (Member member : voters()) {
            ids.add(member.id());
        }
        return ids;
    }

    public boolean isVoter(String id) {
        return member(voters(), id) != null;
    }

    /** Where to reach a member, by name, in whichever list holds it. */
    public Member find(String id) {
        return member(voters(), id);
    }

    private static Member member(List<Member> members, String id) {
        for (Member member : members) {
            if (member.id().equals(id)) {
                return member;
            }
        }
        return null;
    }

    /**
     * Whether these brokers are enough to decide something.
     *
     * <p>The one place the joint rule is expressed, so that an election, a write concern and a
     * membership change cannot disagree about what a majority is. During a transition this is an
     * <em>and</em>: a majority of the list being left behind and a majority of the list being moved
     * to. A set that is a majority of one and not the other decides nothing, which is the entire
     * point — it is what stops the two lists reaching contradictory conclusions while both are live.
     *
     * @param votes the brokers in favour, by id; ids that are not voters are ignored rather than
     *              refused, because a leader counting replica positions does not know, and should
     *              not have to ask, whether a replica that is fetching from it is still a member
     */
    public boolean isDecidedBy(Collection<String> votes) {
        if (isEmpty()) {
            // Nobody to ask. A broker that leads only itself decides everything by itself, which is
            // what a standalone broker has always done.
            return true;
        }
        if (!majority(current, votes)) {
            return false;
        }
        return !isJoint() || majority(previous, votes);
    }

    private static boolean majority(List<Member> members, Collection<String> votes) {
        if (members.isEmpty()) {
            return true;
        }
        int counted = 0;
        for (Member member : members) {
            if (votes.contains(member.id())) {
                counted++;
            }
        }
        return counted >= members.size() / 2 + 1;
    }

    /**
     * The smallest number of votes that could possibly decide something, this broker's own included.
     *
     * <p>Reported rather than used: {@link #isDecidedBy} is what decides, because during a transition
     * no single number is the answer — five votes can be a majority of both lists or of neither,
     * depending on which five. This exists so that an operator asking the broker what it needs gets a
     * number instead of a lecture, and it is the larger of the two majorities while a change is in
     * flight.
     */
    public int quorum() {
        int needed = current.size() / 2 + 1;
        return isJoint() ? Math.max(needed, previous.size() / 2 + 1) : needed;
    }

    /** This configuration with a broker added, as the destination of a change. */
    public Membership with(Member joining) {
        List<Member> next = new ArrayList<>(current);
        next.removeIf(member -> member.id().equals(joining.id()));
        next.add(joining);
        return Membership.of(next);
    }

    /** This configuration with a broker removed, as the destination of a change. */
    public Membership without(String leaving) {
        List<Member> next = new ArrayList<>(current);
        next.removeIf(member -> member.id().equals(leaving));
        return Membership.of(next);
    }

    /** The joint configuration that moves from this one to {@code destination}. */
    public Membership jointWith(Membership destination) {
        if (isJoint()) {
            throw new IllegalStateException(
                    "this cluster is already changing its membership: " + this);
        }
        return new Membership(destination.current(), current);
    }

    @Override
    public String toString() {
        if (isEmpty()) {
            return "no cluster";
        }
        return isJoint()
                ? "joint" + previous + "->" + current
                : current.toString();
    }
}
