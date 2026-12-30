/*
 * The whole console, in one script, with no dependencies and no build step.
 *
 * It talks to the same JSON API a script or a dashboard would, over the same authenticated
 * connection, and it has no privileges of its own: everything it can do, curl can do, and
 * everything it is refused, curl is refused too. That is the point of serving it from the broker
 * rather than giving it a back door -- there is exactly one gate, and the browser queues behind it
 * like everybody else.
 *
 * Three rules this file keeps throughout:
 *
 *   1. Never innerHTML with anything a client supplied. Queue names, subscription names, topic
 *      filters and selectors all come from whoever connected, and a broker whose console runs a
 *      queue name as markup has handed the browser to anybody who can create a queue. Everything
 *      here goes in through textContent.
 *   2. Never let a failed refresh look like a successful one. Numbers on screen that stopped being
 *      true ten minutes ago are worse than no numbers, so a failure says so in a banner and the
 *      bar stops claiming a time it did not reach.
 *   3. Never guess at permission. What the API offers is read from the API, and what the policy
 *      refuses is shown as the refusal the broker wrote, not as a button that silently does
 *      nothing.
 */
'use strict';

(() => {
    const API = '/api/v1/';

    /** How often an idle console asks again. Short enough to watch a drain, long enough to ignore. */
    const REFRESH_MILLIS = 5000;

    /**
     * Whether this deployment offers the writing half of the API at all.
     *
     * <p>Read from the API's own index rather than assumed, because a read-only deployment refuses
     * writes at the endpoint, before the policy is ever consulted -- so a console that showed the
     * buttons would be offering something no principal can do.
     */
    let writesAllowed = false;

    /**
     * How long a question may go unanswered before the page stops calling itself live.
     *
     * <p>A broker that is gone refuses the connection, and one that is suspended, or behind a
     * firewall that drops what it does not like, never answers at all. Only questions have a limit:
     * a write given up on may still have happened, and saying it failed would be a guess.
     */
    const ANSWER_MILLIS = 10000;

    /** How long a question is on screen before it can be agreed to. See {@code ask}. */
    const READ_MILLIS = 500;

    /** The last replication answer, so the promote button knows whether this broker is a follower. */
    let replicationState = null;

    /**
     * What the banner says, kept as two separate things.
     *
     * <p>{@code trouble} is "the last refresh did not finish", and a refresh that succeeds clears it:
     * it describes the connection, and the connection is working again.
     *
     * <p>{@code refused} is "what you asked for was refused", and a refresh does <em>not</em> clear
     * it. A refresh happens on its own every few seconds, so a refusal the timer wipes is a refusal
     * nobody reads -- which is precisely the case of somebody clicking Purge, being told no, and
     * seeing a page that then looks exactly like one where the purge went through. It is put away by
     * acting again: another write, or the Refresh button, which is a deliberate "show me where
     * things stand now".
     */
    let trouble = null;
    let refused = null;

    let timer = null;

    /** Whether the last refresh worked, in the bar, where it can be seen from anywhere on the page. */
    function showStatus(kind, text) {
        const status = el('status');
        status.className = 'status ' + kind;
        status.textContent = text;
    }

    /** When the question on screen was put there. */
    let askedAt = 0;

    /** Set while a write is in flight, so a second click cannot race the first. */
    let writing = false;

    const el = (id) => document.getElementById(id);

    // ---------------------------------------------------------------- the API

    /** A refusal the broker wrote, carried with the status so the caller can tell 403 from 409. */
    class ApiError extends Error {
        constructor(status, message) {
            super(message);
            this.status = status;
        }
    }

    async function request(method, path) {
        let response;
        try {
            response = await fetch(API + path, {
                method: method,
                headers: {'Accept': 'application/json'},
                cache: 'no-store',
                credentials: 'same-origin',
                signal: method === 'GET' ? AbortSignal.timeout(ANSWER_MILLIS) : undefined
            });
        } catch (cause) {
            if (cause.name === 'TimeoutError') {
                throw new ApiError(0, 'the broker has not answered');
            }
            // fetch rejects only when the request never got an answer: the broker is down, the
            // name does not resolve, or the certificate was refused. None of those are statuses.
            throw new ApiError(0, 'could not reach the broker');
        }
        const text = await response.text().catch(() => {
            throw new ApiError(0, 'the broker stopped part way through its answer');
        });
        let body = null;
        if (text.length > 0) {
            try {
                body = JSON.parse(text);
            } catch (cause) {
                body = null;
            }
        }
        if (!response.ok) {
            throw new ApiError(response.status, refusal(response.status, body));
        }
        return body;
    }

    /**
     * What to show for a status the broker refused.
     *
     * <p>The broker's own message is used wherever there is one, because it is written for the
     * person reading it and names the queue, the permission or the leader. The cases below are the
     * ones where the status means something the message cannot say on its own.
     */
    function refusal(status, body) {
        const message = body && typeof body.message === 'string' ? body.message : null;
        if (status === 401) {
            // A fetch does not raise the browser's sign-in dialog; a navigation does. So the only
            // useful instruction is the one that turns this into a navigation.
            return 'the broker did not accept the credentials -- reload the page to sign in again';
        }
        if (status === 403 && !message) {
            return 'this deployment does not allow that';
        }
        if (status === 409) {
            return message ? message + ' (ask the leader instead)' : 'this broker is not the leader';
        }
        if (status === 501) {
            return message || 'the broker does not implement that yet';
        }
        return message || ('the broker answered ' + status);
    }

    // --------------------------------------------------------- small helpers

    const counts = new Intl.NumberFormat();

    function count(value) {
        return typeof value === 'number' ? counts.format(value) : '--';
    }

    /** "1 segment", not "1 segments". A console that cannot count to one reads like a draft. */
    function plural(value, singular) {
        return count(value) + ' ' + (value === 1 ? singular : singular + 's');
    }

    /** Bytes in the largest unit that leaves a number a person can hold in their head. */
    function bytes(value) {
        if (typeof value !== 'number') {
            return '--';
        }
        const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
        let scaled = value;
        let unit = 0;
        while (scaled >= 1024 && unit < units.length - 1) {
            scaled /= 1024;
            unit++;
        }
        const digits = unit === 0 || scaled >= 100 ? 0 : 1;
        return scaled.toFixed(digits) + ' ' + units[unit];
    }

    /** A duration as the two largest units that are not zero, which is how people say them. */
    function duration(millis) {
        if (typeof millis !== 'number') {
            return '--';
        }
        const seconds = Math.floor(millis / 1000);
        if (seconds < 60) {
            return seconds + 's';
        }
        const parts = [
            ['d', Math.floor(seconds / 86400)],
            ['h', Math.floor(seconds / 3600) % 24],
            ['m', Math.floor(seconds / 60) % 60],
            ['s', seconds % 60]
        ].filter((part) => part[1] > 0);
        return parts.slice(0, 2).map((part) => part[1] + part[0]).join(' ');
    }

    function percent(fraction) {
        return typeof fraction === 'number' ? (fraction * 100).toFixed(1) + '%' : '--';
    }

    /** A number in a table, stepping back when it is nought so that the others can be found. */
    function numberCell(row, value) {
        return cell(row, count(value), value === 0 ? 'n zero' : 'n');
    }

    function cell(row, text, className) {
        const td = document.createElement('td');
        td.textContent = text;
        if (className) {
            td.className = className;
        }
        row.appendChild(td);
        return td;
    }

    function badge(text, kind) {
        const span = document.createElement('span');
        span.className = kind ? 'badge ' + kind : 'badge';
        span.textContent = text;
        return span;
    }

    function tile(parent, label, value, note) {
        const div = document.createElement('div');
        div.className = 'tile';
        const labelled = document.createElement('div');
        labelled.className = 'label';
        labelled.textContent = label;
        const valued = document.createElement('div');
        valued.className = 'value';
        if (value instanceof Node) {
            valued.appendChild(value);
        } else {
            valued.textContent = value;
        }
        div.appendChild(labelled);
        div.appendChild(valued);
        if (note) {
            const noted = document.createElement('div');
            noted.className = 'note';
            noted.textContent = note;
            div.appendChild(noted);
        }
        parent.appendChild(div);
        return div;
    }

    /** One row saying why a table is empty, which is not the same as a table that failed to load. */
    function placeholder(body, columns, text) {
        const row = document.createElement('tr');
        const td = document.createElement('td');
        td.colSpan = columns;
        td.className = 'empty';
        td.textContent = text;
        row.appendChild(td);
        body.replaceChildren(row);
    }

    function showProblem() {
        // Both, when there are both: a broker that has gone away since refusing something is two
        // facts, and dropping either leaves the person guessing at the other.
        const text = [refused, trouble].filter(Boolean).join(' \u00b7 ');
        const banner = el('problem');
        if (banner.textContent === text) {
            // Every refresh comes through here, and a banner written again is read out again.
            return;
        }
        banner.textContent = text;
        banner.hidden = text.length === 0;
    }

    // -------------------------------------------------------------- actions

    /**
     * Runs a write, then refreshes.
     *
     * <p>The refresh is not optional and is not skipped when the write fails: a write that was
     * refused may still have been preceded by somebody else's that was not, and the numbers a
     * person decides from should be the broker's, not this page's memory of them.
     */
    async function write(method, path, button) {
        if (writing) {
            return;
        }
        writing = true;
        disableActions(true);
        // Whatever was refused before is not what is happening now.
        refused = null;
        showProblem();
        try {
            await request(method, path);
        } catch (failed) {
            refused = failed.message;
        } finally {
            writing = false;
            await refresh();
            showProblem();
        }
    }

    function disableActions(disabled) {
        document.querySelectorAll('button[data-action]').forEach((button) => {
            button.disabled = disabled;
        });
    }

    /**
     * A button that changes something.
     *
     * <p>Marked with {@code data-action} so that every one of them can be disabled together while a
     * write is in flight, and never created at all when the deployment withholds writes -- a
     * disabled button that can never be enabled is an advertisement for something that is not on
     * offer.
     */
    function action(label, title, danger, run) {
        const button = document.createElement('button');
        button.type = 'button';
        button.textContent = label;
        button.title = title;
        button.dataset.action = '';
        if (danger) {
            button.className = 'danger';
        }
        button.addEventListener('click', run);
        return button;
    }

    /**
     * Puts a question over the page and answers whether it was agreed to.
     *
     * <p>Cancel has the focus, and Escape is a Cancel: whoever presses Enter without reading has
     * lost nothing. The button that goes ahead says what it does, since "OK" is an answer to
     * whatever somebody thought they were asked.
     *
     * <p>It cannot be agreed to in its first half second. The second press of a double click on Purge
     * lands on whatever has appeared under the pointer, and in a narrow window that is this button.
     *
     * <p>The page goes on refreshing underneath, which a browser's own dialog would have stopped.
     */
    function ask(question, paragraphs, verb) {
        const dialog = el('ask');
        if (dialog.open) {
            return Promise.resolve(false);
        }
        el('askTitle').textContent = question;
        el('askBody').replaceChildren(...paragraphs.map((text) => {
            const paragraph = document.createElement('p');
            paragraph.textContent = text;
            return paragraph;
        }));
        el('askYes').textContent = verb;
        // Kept from one question to the next, so an Escape now would repeat the last answer.
        dialog.returnValue = '';
        askedAt = performance.now();
        dialog.showModal();
        el('askNo').focus();
        return new Promise((answered) => {
            dialog.addEventListener('close', () => answered(dialog.returnValue === 'yes'),
                    {once: true});
        });
    }

    // ------------------------------------------------------------ rendering

    function renderQueues(queues, subscriptions) {
        const body = el('queues').tBodies[0];
        // A subscription's queue is shown under Subscriptions, with its filter and selector beside
        // it, so listing it here as well would be the same row twice. Only the ones a live
        // subscription claims are folded away: a queue left behind by a subscription that is gone
        // stays visible here, which is the one case an operator actually has to act on.
        const claimed = new Set(subscriptions.map((subscription) => subscription.queue));
        const shown = queues.filter((queue) => !claimed.has(queue.queue));
        const folded = queues.length - shown.length;

        el('queueCount').textContent = count(shown.length);
        el('queueNote').textContent = folded > 0
            ? plural(folded, 'more queue') + (folded === 1 ? ' backs a subscription and is'
                    : ' back subscriptions and are') + ' listed there.'
            : '';

        if (shown.length === 0) {
            placeholder(body, 9, queues.length === 0
                ? 'This broker has no queues yet.'
                : 'Every queue on this broker backs a subscription.');
            return;
        }
        shown.sort((left, right) => left.queue.localeCompare(right.queue));
        body.replaceChildren(...shown.map(queueRow));
    }

    function queueRow(queue) {
        const row = document.createElement('tr');
        cell(row, queue.queue, 'mono name');
        cell(row, '').appendChild(badge(queue.persistent ? 'Persistent' : 'In memory'));
        numberCell(row, queue.depth);
        numberCell(row, queue.inFlight);
        numberCell(row, queue.held);
        numberCell(row, queue.inDoubt);
        numberCell(row, queue.totalEnqueued);
        numberCell(row, queue.totalAcknowledged);

        const actions = cell(row, '', 'actions');
        if (!writesAllowed) {
            return row;
        }
        actions.appendChild(action('Purge', 'Delete every message on this queue', true, async () => {
            if (await confirmLoss('Purge ' + queue.queue + '?', queue.depth,
                    'Messages that have not been acknowledged yet are deleted too.',
                    'Purge queue')) {
                write('POST', 'queues/' + encodeURIComponent(queue.queue) + '/purge');
            }
        }));
        actions.appendChild(action('Delete', 'Remove this queue and everything on it', true, async () => {
            if (await confirmLoss('Delete ' + queue.queue + '?', queue.depth,
                    'The queue is removed; producers that write to it will be refused.',
                    'Delete queue')) {
                write('DELETE', 'queues/' + encodeURIComponent(queue.queue));
            }
        }));
        return row;
    }

    /**
     * Asks before something irreversible, and says how much of it there is.
     *
     * <p>"Are you sure?" is not a question anybody can answer. "Purge orders? 41,902 messages will
     * be deleted" is, and the number is the whole reason to ask.
     */
    function confirmLoss(question, depth, consequence, verb) {
        const loss = typeof depth === 'number' && depth > 0
            ? count(depth) + (depth === 1 ? ' message' : ' messages') + ' will be deleted.'
            : 'There are no messages on it right now.';
        return ask(question, [loss, consequence], verb);
    }

    function renderSubscriptions(subscriptions) {
        const body = el('subscriptions').tBodies[0];
        el('subscriptionCount').textContent = count(subscriptions.length);
        if (subscriptions.length === 0) {
            placeholder(body, 7, 'Nobody has subscribed to a topic yet.');
            return;
        }
        const sorted = subscriptions.slice()
            .sort((left, right) => left.name.localeCompare(right.name));
        body.replaceChildren(...sorted.map(subscriptionRow));
    }

    function subscriptionRow(subscription) {
        const row = document.createElement('tr');
        cell(row, subscription.name, 'mono name');
        cell(row, subscription.topicFilter, 'mono');
        // The API leaves the selector out when there is none, rather than sending an empty string,
        // so that this cell can say so instead of being blank.
        cell(row, subscription.selector || 'None', subscription.selector ? 'mono' : 'muted');
        cell(row, '').appendChild(badge(subscription.durable ? 'Durable' : 'Non-durable'));
        numberCell(row, subscription.depth);
        numberCell(row, subscription.inFlight);

        const actions = cell(row, '', 'actions');
        if (writesAllowed) {
            actions.appendChild(action('Unsubscribe',
                    'Remove this subscription and the queue behind it', true, async () => {
                if (await confirmLoss('Unsubscribe ' + subscription.name + '?', subscription.depth,
                        'New publications to ' + subscription.topicFilter
                                + ' will no longer be kept for it.', 'Unsubscribe')) {
                    write('DELETE', 'subscriptions/' + encodeURIComponent(subscription.name));
                }
            }));
        }
        return row;
    }

    /**
     * The branches prepared here and not resolved, and the two buttons that resolve one.
     *
     * <p>Hidden when there are none, and hidden when the broker refused the question -- which it
     * does for a principal without rights over the whole broker, since the list names distributed
     * transactions that are somebody else's business.
     *
     * <p>Shown above everything but the totals, because when this panel has anything
     * in it, it is the most important thing on the page: every row is a message nobody will ever be
     * offered until a human or a transaction manager decides something.
     */
    function renderTransactions(transactions) {
        const section = el('transactionsSection');
        const branches = transactions === null ? [] : (transactions.transactions || []);
        section.hidden = branches.length === 0;
        if (branches.length === 0) {
            return;
        }
        el('transactionCount').textContent = count(branches.length);
        el('transactions').tBodies[0].replaceChildren(...branches.map(branchRow));
    }

    function branchRow(branch) {
        const row = document.createElement('tr');
        // Never shortened. Two branches of one global transaction differ only in their qualifier,
        // which is at the end, and an operator who resolved the wrong one because the console
        // elided the difference would have no way of putting it back.
        cell(row, branch.xid, 'mono');
        // Not through count(). A format identifier is a name written as a number, not a quantity,
        // and grouping its digits -- 131077 shown as 1,31,077 under some locales -- makes it look
        // like something it is not and stops it matching the identifier beside it.
        cell(row, String(branch.formatId), 'mono n');
        cell(row, branch.globalTransactionId, 'mono');

        const actions = cell(row, '', 'actions');
        if (!writesAllowed) {
            return row;
        }
        actions.appendChild(action('Commit', 'Apply this transaction\u2019s work', true, async () => {
            if (await ask('Commit ' + branch.xid + '?', [
                'Its messages are delivered and its acknowledgements take effect.',
                'Commit only if the transaction manager says this transaction committed.'
            ], 'Commit transaction')) {
                write('POST', 'transactions/' + encodeURIComponent(branch.xid) + '/commit');
            }
        }));
        actions.appendChild(action('Roll back', 'Abandon this transaction\u2019s work', true, async () => {
            if (await ask('Roll back ' + branch.xid + '?', [
                'Its messages go back for redelivery and its puts are discarded.',
                'Roll back only if the transaction manager says this transaction did not commit.'
            ], 'Roll back transaction')) {
                write('POST', 'transactions/' + encodeURIComponent(branch.xid) + '/rollback');
            }
        }));
        return row;
    }

    function renderBroker(broker) {
        const cards = el('brokerCards');
        cards.replaceChildren();
        tile(cards, 'Depth', count(broker.totalDepth), count(broker.totalInFlight) + ' in flight');
        tile(cards, 'Queues', count(broker.queues), 'subscriptions included');
        tile(cards, 'Live messages', count(broker.liveMessages),
                count(broker.unsettledDeliveries) + ' unsettled');
        tile(cards, 'Open transactions', count(broker.openTransactions),
                plural(broker.parkedRequests, 'parked request'));
        tile(cards, 'Log', bytes(broker.logBytes),
                plural(broker.logSegments, 'segment') + ', next '
                        + count(broker.nextLogSequence));
        if (broker.bodyCache) {
            // The API sends no hit rate at all on a broker that has not read a body yet, rather
            // than a zero that would read as a cache which is missing everything.
            tile(cards, 'Body cache hits',
                    typeof broker.bodyCache.hitRate === 'number'
                            ? percent(broker.bodyCache.hitRate) : 'no reads yet',
                    bytes(broker.bodyCache.bytes) + ' of ' + bytes(broker.bodyCache.maxBytes));
        }
        tile(cards, 'Uptime', duration(broker.uptimeMillis));

        const header = el('broker');
        header.replaceChildren();
        // A v belongs on a number. An unreleased build calls itself "development", and "vdevelopment"
        // is not a thing.
        header.appendChild(badge(/^[0-9]/.test(broker.version)
                ? 'v' + broker.version : broker.version));
        header.appendChild(badge(broker.encrypted ? 'TLS on' : 'No TLS'));
        header.appendChild(badge(
                broker.authenticationRequired ? 'Sign-in required' : 'No sign-in'));
        if (!writesAllowed) {
            header.appendChild(badge('Read-only'));
        }

        renderBrokerActions();
    }

    function renderBrokerActions() {
        const tasks = el('brokerActions');
        tasks.replaceChildren();
        el('maintenanceSection').hidden = !writesAllowed;
        if (!writesAllowed) {
            return;
        }
        task(tasks, 'Prune log', 'Discard log segments nothing still needs.', false,
                () => write('POST', 'log/prune'));
        task(tasks, 'Reload security', 'Re-read the user file and the access policy.', false,
                () => write('POST', 'security/reload'));
        // Offered only where it can do something: promoting the broker that already leads is a
        // no-op, and on a standalone broker there is nothing to promote away from.
        if (replicationState && replicationState.role !== 'leader'
                && replicationState.state !== 'standalone') {
            task(tasks, 'Promote', 'Make this broker the leader.', true, async () => {
                if (await ask('Promote this broker to leader?', [
                    'Do this only when the current leader is gone.',
                    'Promoting a broker that is behind loses whatever it has not received.'
                ], 'Promote broker')) {
                    write('POST', 'replication/promote');
                }
            });
        }
    }

    /** One thing that can be done to the broker, with what it does written beside it. */
    function task(parent, label, does, danger, run) {
        const div = document.createElement('div');
        div.className = 'task';
        const text = document.createElement('span');
        text.className = 'muted';
        text.textContent = does;
        div.appendChild(text);
        div.appendChild(action(label, does, danger, run));
        parent.appendChild(div);
    }

    function renderReplication(replication) {
        replicationState = replication;
        const section = el('clusterSection');
        if (!replication || replication.state === 'standalone') {
            section.hidden = true;
            return;
        }
        section.hidden = false;
        const cards = el('cluster');
        cards.replaceChildren();
        tile(cards, 'Role', badge(replication.role,
                replication.role === 'leader' ? 'leader' : ''), 'state: ' + replication.state);
        tile(cards, 'Leader', replication.leaderId || 'none known',
                'voted for ' + (replication.votedFor || 'nobody'));
        tile(cards, 'Epoch', count(replication.epoch), 'last ' + count(replication.lastEpoch));
        tile(cards, 'Next sequence', count(replication.nextSequence),
                replication.acceptingWrites ? 'accepting writes' : 'not accepting writes');
        tile(cards, 'Quorum', count(replication.quorum) + ' of ' + count(replication.clusterSize),
                plural(replication.minimumReplicas, 'replica') + ' required to commit');
        (replication.replicas || []).forEach((replica) => {
            tile(cards, 'Replica ' + replica.replicaId, count(replica.acknowledgedSequence),
                    (replica.caughtUp ? 'caught up' : 'behind') + ', heard from '
                            + duration(replica.millisSinceContact) + ' ago');
        });
    }

    // -------------------------------------------------------------- the loop

    /**
     * Asks the broker everything, once.
     *
     * <p>The requests go out together rather than one after another: they are independent, and a
     * console that walks them in order shows a page assembled from as many different moments.
     *
     * <p>Replication and the in-doubt list are each allowed to fail on their own without taking the
     * refresh down with them. A broker that is not replicating is not a broker with a problem, and a
     * principal who may browse queues but not administer the broker is not either.
     */
    async function refresh() {
        try {
            const [index, broker, queues, subscriptions, replication, transactions]
                    = await Promise.all([
                request('GET', ''),
                request('GET', 'broker'),
                request('GET', 'queues'),
                request('GET', 'subscriptions'),
                request('GET', 'replication').catch(() => null),
                // Refused for a principal without rights over the broker, which is not a fault and
                // must not take the rest of the page down with it.
                request('GET', 'transactions').catch(() => null)
            ]);

            writesAllowed = index.writesAllowed === true;
            renderReplication(replication);
            renderTransactions(transactions);
            renderQueues(queues.queues || [], subscriptions.subscriptions || []);
            renderSubscriptions(subscriptions.subscriptions || []);
            renderBroker(broker);

            trouble = null;
            showProblem();
            showStatus('live', 'Live');
            el('refreshed').textContent = 'as of ' + new Date().toLocaleTimeString();
        } catch (failed) {
            trouble = failed.message;
            showProblem();
            showStatus('stale', 'Not updating');
            // Deliberately not cleared: the numbers above are still the last ones the broker gave,
            // and the bar saying when that was is what makes them readable as old rather than
            // current.
            const refreshed = el('refreshed');
            if (refreshed.textContent) {
                refreshed.textContent = refreshed.textContent.replace(/^as of/, 'last reached');
            }
        } finally {
            disableActions(false);
        }
    }

    /**
     * Refreshes on a timer, but never while the tab is in the background.
     *
     * <p>A console is the sort of page that gets left open on a spare monitor for a month. Asking a
     * broker five questions every five seconds forever, for a tab nobody is looking at, is work the
     * broker is doing instead of its job.
     */
    function schedule() {
        if (timer !== null) {
            clearInterval(timer);
            timer = null;
        }
        if (!document.hidden) {
            timer = setInterval(refresh, REFRESH_MILLIS);
        }
    }

    document.addEventListener('visibilitychange', () => {
        if (!document.hidden) {
            refresh();
        }
        schedule();
    });

    el('askNo').addEventListener('click', () => el('ask').close(''));
    el('askYes').addEventListener('click', () => {
        if (performance.now() - askedAt >= READ_MILLIS) {
            el('ask').close('yes');
        }
    });

    el('refresh').addEventListener('click', () => {
        // A deliberate "show me where things stand now", which is also how a refusal is put away.
        refused = null;
        refresh();
    });

    refresh();
    schedule();
})();
