/*
 * The whole console, in one script, with no dependencies and no build step.
 *
 * It talks to the same JSON API a script or a dashboard would, over the same authenticated
 * connection, and it has no privileges of its own: everything it can do, curl can do, and
 * everything it is refused, curl is refused too. That is the point of serving it from the broker
 * rather than giving it a back door -- there is exactly one gate, and the browser queues behind it
 * like everybody else.
 *
 * Four rules this file keeps throughout:
 *
 *   1. Never innerHTML with anything a client supplied. Queue names, subscription names, topic
 *      filters and selectors all come from whoever connected, and a broker whose console runs a
 *      queue name as markup has handed the browser to anybody who can create a queue. Everything
 *      here goes in through textContent.
 *   2. Never let a failed refresh look like a successful one. Numbers on screen that stopped being
 *      true ten minutes ago are worse than no numbers, so a failure says so in a banner and the
 *      bar stops claiming a time it did not reach.
 *   3. Never keep a password. It is sent once, to sign in, and what the page holds afterwards is a
 *      cookie it cannot read. Signing out reloads the page, so nothing that was on it stays.
 *   4. Never guess at permission. What the API offers is read from the API, and what the policy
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
     * The id of the session this page was opened with, or empty when nobody has to sign in.
     *
     * <p>Sent with everything, and the broker answers 401 if the cookie has since become somebody
     * else's: tabs share one, and a page that says one name must not act under another.
     */
    let openedAs = '';

    /** Whether this broker asks who is asking. One with no user file does not. */
    let signInRequired = false;

    /** The last queues and subscriptions, so that typing in the filter need not ask again. */
    let listed = {queues: [], subscriptions: []};

    /**
     * How long a question may go unanswered before the page stops calling itself live.
     *
     * <p>A broker that is gone refuses the connection, and one that is suspended, or behind a
     * firewall that drops what it does not like, never answers at all. A write has no such limit: one
     * given up on may still have happened, and saying it failed would be a guess. Signing in and out
     * do have it, being harmless to do twice.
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

    /** How the last write came out, if not well, for the form to say should the session have ended. */
    let outcome = '';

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

    /**
     * Asks the broker something.
     *
     * <p>{@code X-RelayMQ-Console} is what has the broker look at the cookie rather than for a
     * password, and answer with a plain refusal rather than one that brings up the browser's own
     * dialog.
     */
    async function request(method, path, authorization) {
        let response;
        try {
            response = await fetch(API + path, {
                method: method,
                headers: Object.assign({'Accept': 'application/json', 'X-RelayMQ-Console': openedAs},
                        authorization ? {'Authorization': authorization} : {}),
                cache: 'no-store',
                credentials: 'same-origin',
                signal: method === 'GET' || path === 'session'
                        ? AbortSignal.timeout(ANSWER_MILLIS) : undefined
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
            return message || 'the broker did not accept that';
        }
        if (status === 403 && !message) {
            return 'this deployment does not allow that';
        }
        if (status === 409 && body && body.error === 'NOT_LEADER') {
            return message ? message + ' (ask the leader instead)' : 'this broker is not the leader';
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
     *
     * @param done what to do once the broker has done it, before the page is refreshed
     * @param told what to do with a failure in place of putting it in the banner, for a form that is
     *             still open over it; answers whether it did
     */
    function write(method, path, done, told) {
        return perform(() => request(method, path), done, told);
    }

    /** The same, for something that takes more than one request. */
    async function perform(work, done, told) {
        if (writing) {
            return;
        }
        writing = true;
        disableActions(true);
        // Whatever was refused before is not what is happening now.
        refused = null;
        outcome = '';
        showProblem();
        try {
            const answer = await work();
            if (done) {
                done(answer);
            }
        } catch (failed) {
            if (!told || !told(failed)) {
                refused = failed.message;
            }
            outcome = failed.partly ? 'The last thing you asked for was done in part. ' + failed.message + '. '
                : failed.status === 0
                ? 'There was no answer to the last thing you asked for, which may have been done. '
                : failed.status === 401 ? 'The last thing you asked for was not done. '
                : 'The last thing you asked for was refused: ' + failed.message + '. ';
        } finally {
            // Which is also what finds out that the session is over, when that is why.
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

    function renderQueues() {
        const {queues, subscriptions} = listed;
        const body = el('queues').tBodies[0];
        // A subscription's queue is shown under Subscriptions, with its filter and selector beside
        // it, so listing it here as well would be the same row twice. Only the ones a live
        // subscription claims are folded away: a queue left behind by a subscription that is gone
        // stays visible here, which is the one case an operator actually has to act on.
        const claimed = new Set(subscriptions.map((subscription) => subscription.queue));
        const own = queues.filter((queue) => !claimed.has(queue.queue));
        const folded = queues.length - own.length;
        const wanted = el('queueFilter').value.trim().toLowerCase();
        const shown = own.filter((queue) => queue.queue.toLowerCase().includes(wanted));

        el('newQueue').hidden = !writesAllowed;
        el('queueCount').textContent = count(own.length);
        // Said whenever the table is not all there is, so that a filter somebody forgot, or a queue
        // listed on another page, is never taken for a queue that has gone.
        el('queueNote').textContent = [
            wanted ? count(shown.length) + ' of ' + plural(own.length, 'queue') + ' shown.' : '',
            folded > 0 ? plural(folded, 'more queue') + (folded === 1 ? ' backs a subscription and is'
                    : ' back subscriptions and are') + ' listed there.' : ''
        ].filter(Boolean).join(' ');

        renderDeepest();
        if (shown.length === 0) {
            placeholder(body, 9, queues.length === 0 ? 'This broker has no queues yet.'
                : own.length === 0 ? 'Every queue on this broker backs a subscription.'
                : 'No queue has that in its name.');
            return;
        }
        shown.sort((left, right) => left.queue.localeCompare(right.queue));
        body.replaceChildren(...shown.map(queueRow));
    }

    /**
     * The five with most waiting, which is the first thing anybody opens a console to find out.
     *
     * <p>A subscription's among them, under its own name: one whose consumer has gone is the usual
     * reason for a deep queue that nobody remembers making.
     */
    function renderDeepest() {
        const names = new Map(listed.subscriptions.map((subscription) =>
            [subscription.queue, subscription.name]));
        const deepest = listed.queues.filter((queue) => queue.depth > 0)
            .sort((left, right) => right.depth - left.depth).slice(0, 5);
        el('deepest').replaceChildren(...deepest.map((queue) => {
            const item = document.createElement('li');
            const name = document.createElement('span');
            name.className = 'mono';
            name.textContent = names.get(queue.queue) || queue.queue;
            if (names.has(queue.queue)) {
                const kind = document.createElement('span');
                kind.className = 'muted';
                kind.textContent = 'subscription';
                name.append(' ', kind);
            }
            const bar = document.createElement('progress');
            bar.max = deepest[0].depth;
            bar.value = queue.depth;
            bar.setAttribute('aria-hidden', 'true');
            const depth = document.createElement('span');
            depth.className = 'n';
            depth.textContent = count(queue.depth);
            item.append(name, bar, depth);
            return item;
        }));
        if (deepest.length === 0) {
            const item = document.createElement('li');
            const text = document.createElement('span');
            text.className = 'muted';
            text.textContent = 'Nothing is waiting on any queue.';
            item.append(text);
            el('deepest').append(item);
        }
    }

    // --------------------------------------------------------------- charts

    /** Longer than this without a refresh is a gap in the line, not a line drawn across it. */
    const GAP_MILLIS = 4 * REFRESH_MILLIS;

    /**
     * The least time between two entries. The broker counts at some moment between being asked and
     * answering, and over a short enough while that uncertainty is most of what a rate would be.
     */
    const APART_MILLIS = 2000;

    /** How far back the charts go. The broker keeps no history, so this is what the page has seen. */
    const HISTORY_MILLIS = 15 * 60 * 1000;

    /** One entry for each refresh: when, what was there, and how fast it was moving. */
    const history = [];

    /** The last totals of each queue, which the next refresh is measured against. */
    let totals = null;

    /** The last refresh asked for before each queue was purged from here. */
    const purged = new Map();

    /**
     * Adds what a refresh found to what the charts draw.
     *
     * <p>The rates come from each queue's lifetime totals and not from the broker's: a queue deleted
     * since takes its totals with it, and a sum over all of them would fall and be drawn as traffic
     * running backwards. One that is new since has nothing to be measured against until next time.
     *
     * <p>Nor has one purged from here, since the totals count that as acknowledging and the chart is
     * not of that. A refresh asked for before the purge may be answered after it, and is no measure
     * either.
     */
    function remember(turn, broker, queues) {
        const now = performance.now();
        if (totals !== null && now - totals.at < APART_MILLIS) {
            return;
        }
        const next = new Map(queues.filter((queue) => !(turn <= purged.get(queue.queue)))
            .map((queue) => [queue.queue, [queue.totalEnqueued, queue.totalAcknowledged]]));
        let rates = [null, null];
        if (totals !== null) {
            const seconds = (now - totals.at) / 1000;
            rates = [0, 1].map((which) => {
                let moved = 0;
                next.forEach((value, queue) => {
                    const before = totals.queues.get(queue);
                    if (before) {
                        moved += Math.max(0, value[which] - before[which]);
                    }
                });
                return moved / seconds;
            });
        }
        totals = {at: now, queues: next};
        history.push({at: now, clock: new Date(), rates: rates,
            depths: [broker.totalDepth, broker.totalInFlight]});
        while (history.length > 0 && now - history[0].at > HISTORY_MILLIS) {
            history.shift();
        }
    }

    function rate(value) {
        return value >= 100 || value === 0 ? count(Math.round(value)) : value.toFixed(1);
    }

    function renderCharts() {
        drawChart(el('rateChart'), el('rateKey'), ['Enqueued', 'Acknowledged'],
            (entry) => entry.rates, rate);
        drawChart(el('depthChart'), el('depthKey'), ['Waiting', 'In flight'],
            (entry) => entry.depths, count);
    }

    function drawn(name, attributes, text) {
        const node = document.createElementNS('http://www.w3.org/2000/svg', name);
        Object.entries(attributes).forEach(([key, value]) => node.setAttribute(key, value));
        if (text !== undefined) {
            node.textContent = text;
        }
        return node;
    }

    /** The next round number up, so that the lines across the chart are worth reading. */
    function roundUp(value) {
        if (value <= 4) {
            return 4;
        }
        const unit = Math.pow(10, Math.floor(Math.log10(value)));
        return [1, 2, 4, 5, 8, 10].map((step) => step * unit).find((step) => step >= value);
    }

    /**
     * Two lines over the time this page has been open.
     *
     * <p>The key above each says what the lines are and what they stand at now, so neither colour nor
     * pointing at anything is needed to read them.
     */
    function drawChart(host, key, names, values, format) {
        const entries = history.filter((entry) => values(entry)[0] !== null);
        const last = entries[entries.length - 1];
        key.replaceChildren(...names.map((name, which) => {
            const span = document.createElement('span');
            const line = document.createElement('i');
            line.className = 's' + (which + 1);
            const now = document.createElement('b');
            now.textContent = last ? format(values(last)[which]) : '--';
            span.append(line, name, now);
            return span;
        }));
        if (entries.length < 2) {
            const waiting = document.createElement('p');
            waiting.className = 'waiting';
            waiting.textContent = 'Drawn from what this page sees while it is open.';
            host.replaceChildren(waiting);
            return;
        }
        if (host.clientWidth === 0) {
            return;
        }
        const style = getComputedStyle(host);
        const width = host.clientWidth - parseFloat(style.paddingLeft) - parseFloat(style.paddingRight);
        const height = host.clientHeight - parseFloat(style.paddingTop)
            - parseFloat(style.paddingBottom);
        const top = 8;
        const bottom = height - 20;
        const most = roundUp(Math.max(...entries.flatMap(values)));
        const left = 12 + 6.5 * Math.max(...[most, most / 2].map((value) => count(value).length));
        const right = width - 8;
        const first = entries[0].at;
        const x = (entry) => left + (right - left) * (entry.at - first) / (last.at - first);
        const y = (value) => bottom - (bottom - top) * value / most;

        const svg = drawn('svg', {viewBox: '0 0 ' + width + ' ' + height, role: 'img',
            'aria-label': names.map((name, which) => name + ' ' + format(values(last)[which]))
                .join(', ')});
        [0, most / 2, most].forEach((value) => {
            svg.append(drawn('line', {class: 'grid', x1: left, x2: right, y1: y(value), y2: y(value)}),
                drawn('text', {x: left - 8, y: y(value) + 4, 'text-anchor': 'end'}, count(value)));
        });
        svg.append(drawn('text', {x: left, y: height - 3}, entries[0].clock.toLocaleTimeString()),
            drawn('text', {x: right, y: height - 3, 'text-anchor': 'end'},
                last.clock.toLocaleTimeString()));
        names.forEach((name, which) => {
            const path = entries.map((entry, index) =>
                (index === 0 || entry.at - entries[index - 1].at > GAP_MILLIS ? 'M' : 'L')
                    + x(entry).toFixed(1) + ' ' + y(values(entry)[which]).toFixed(1)).join('');
            svg.append(drawn('path', {class: 'line s' + (which + 1), d: path}));
        });

        const marks = drawn('g', {});
        svg.append(marks);
        const tip = document.createElement('div');
        tip.className = 'tip';
        tip.hidden = true;
        const point = (event) => {
            const at = event.clientX - svg.getBoundingClientRect().left;
            const entry = entries.reduce((near, one) =>
                Math.abs(x(one) - at) < Math.abs(x(near) - at) ? one : near);
            marks.replaceChildren(
                drawn('line', {class: 'cross', x1: x(entry), x2: x(entry), y1: top, y2: bottom}),
                ...names.map((name, which) => drawn('circle', {class: 'dot s' + (which + 1),
                    cx: x(entry), cy: y(values(entry)[which]), r: 4.5})));
            tip.replaceChildren(...[entry.clock.toLocaleTimeString()].concat(names.map(
                (name, which) => name + ' ' + format(values(entry)[which]))).map((text) => {
                const line = document.createElement('div');
                line.textContent = text;
                return line;
            }));
            tip.hidden = false;
            const beside = x(entry) + 28;
            tip.style.left = (beside + tip.offsetWidth > width ? x(entry) - tip.offsetWidth : beside)
                + 'px';
        };
        svg.addEventListener('pointermove', point);
        svg.addEventListener('pointerdown', point);
        svg.addEventListener('pointerleave', () => {
            tip.hidden = true;
            marks.replaceChildren();
        });
        host.replaceChildren(svg, tip);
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
        if (DEAD_LETTERS.test(queue.queue) && queue.depth > 0) {
            actions.appendChild(action('Requeue',
                    'Send these messages back to the queues they came from', false, async () => {
                if (await ask('Requeue ' + queue.queue + '?', [
                    (queue.depth === 1 ? 'Its message goes' : 'Its ' + count(queue.depth)
                        + ' messages go') + ' back to where consumers gave up on '
                        + (queue.depth === 1 ? 'it' : 'them') + ', to be tried again.',
                    'If what made them fail has not been put right, they will be back here.'],
                        'Requeue')) {
                    perform(() => requeue(queue.queue), (left) => {
                        refused = left;
                    });
                }
            }));
        }
        actions.appendChild(action('Purge', 'Delete every message on this queue', true, async () => {
            if (await confirmLoss('Purge ' + queue.queue + '?', queue.depth,
                    'Messages that have not been acknowledged yet are deleted too.',
                    'Purge queue')) {
                write('POST', 'queues/' + encodeURIComponent(queue.queue) + '/purge', () => {
                    purged.set(queue.queue, asked);
                    if (totals !== null) {
                        totals.queues.delete(queue.queue);
                    }
                });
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
     * The names a dead letter queue is given if nobody chooses one, and most that somebody would. The
     * listing does not say which queues are, and a button on all of them would mean nothing on most.
     */
    const DEAD_LETTERS = /dlq|dead[^a-z]?letter/i;

    /**
     * Goes through a dead letter queue once, asking on from where the broker stopped, and answers with
     * what there is to say about the messages that stayed, or null.
     *
     * <p>As many as there were at the start and no more: others may be dead-lettered while this runs.
     */
    async function requeue(name) {
        const all = {moved: 0, noSource: 0, noQueue: 0, notAuthorized: 0, queueFull: 0, faulty: 0};
        let part = {next: ''};
        let there = Infinity;
        let seen = 0;
        do {
            const after = part.next;
            try {
                part = await request('POST', 'queues/' + encodeURIComponent(name) + '/requeue'
                    + (after === '' ? '' : '?after=' + encodeURIComponent(after)));
            } catch (failed) {
                if (all.moved > 0) {
                    failed.message = count(all.moved) + (all.moved === 1 ? ' message' : ' messages')
                        + ' left ' + name + ' before this: ' + failed.message;
                    failed.partly = true;
                }
                throw failed;
            }
            if (after === '') {
                there = part.moved + part.waiting;
            }
            for (const what of Object.keys(all)) {
                all[what] += part[what];
                seen += part[what];
            }
        } while (part.next !== '' && seen < there);
        const why = [
            [part.inFlight, 'with a consumer'],
            [all.noSource, 'not dead-lettered by the broker'],
            [all.noQueue, 'from a queue that is no longer there'],
            [all.notAuthorized, 'from a queue you may not write to'],
            [all.queueFull, 'for a queue that is full'],
            [all.faulty, 'could not be moved; the broker\u2019s log says why']]
            .filter(([messages]) => messages > 0)
            .map(([messages, reason]) => count(messages) + ' ' + reason);
        return why.length === 0 ? null : count(all.moved) + (all.moved === 1 ? ' message' : ' messages')
            + ' left ' + name + '. Still there: ' + why.join('; ') + '.';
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

    function renderSubscriptions() {
        const subscriptions = listed.subscriptions;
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
     * <p>And while there are any, the first page says so above its own totals: every one is a message
     * nobody will ever be offered until a human or a transaction manager decides something.
     *
     * <p>A leader does not say what is in doubt until its replicas have the same. That is said as well,
     * and what was listed before is taken away: nobody should decide anything by it.
     */
    function renderTransactions(transactions) {
        const notice = el('doubtNotice');
        if (transactions !== null && transactions.unknown) {
            offer('transactions', true);
            notice.hidden = false;
            notice.textContent = 'Not known which transactions are in doubt';
            el('transactionCount').textContent = '?';
            placeholder(el('transactions').tBodies[0], 4, transactions.unknown);
            return;
        }
        const branches = transactions === null ? [] : (transactions.transactions || []);
        offer('transactions', branches.length > 0);
        notice.hidden = branches.length === 0;
        notice.textContent = plural(branches.length, 'transaction') + ' in doubt, waiting for a decision';
        el('transactionCount').textContent = count(branches.length);
        if (branches.length === 0) {
            placeholder(el('transactions').tBodies[0], 4, 'Nothing is in doubt.');
            return;
        }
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
        offer('maintenance', writesAllowed);
        if (!writesAllowed) {
            return;
        }
        task(tasks, 'Prune log', 'Discard log segments nothing still needs.', false,
                () => write('POST', 'log/prune'));
        task(tasks, 'Reload security', 'Re-read the user file, the access policy and the certificate.'
                + ' Clients whose user has been removed or changed are disconnected.'
                + (signInRequired ? ' Everybody using this console, you included, signs in again.' : ''),
                false,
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
        const alone = !replication || replication.state === 'standalone';
        offer('replication', !alone);
        if (alone) {
            return;
        }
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
     * <p>Replication and the in-doubt list may each be refused without taking the refresh down with
     * them: a principal who may browse queues but not administer the broker is not a problem. Not
     * being answered is, and must not be shown as there being nothing in doubt. A leader without its
     * replicas does not answer the second, and is the one whose other numbers matter most.
     *
     * <p>Two of these can overlap, when somebody presses Refresh or a write has finished. The answer
     * to the later question is the one that stays.
     */
    async function refresh() {
        const turn = ++asked;
        waiting++;
        try {
            const [index, broker, queues, subscriptions, replication, transactions]
                    = await Promise.all([
                request('GET', ''),
                request('GET', 'broker'),
                request('GET', 'queues'),
                request('GET', 'subscriptions'),
                request('GET', 'replication').catch(unlessRefused),
                // Refused for a principal without rights over the broker, which is not a fault and
                // must not take the rest of the page down with it.
                request('GET', 'transactions').catch(unlessNotKnown)
            ]);
            if (turn < shown) {
                return;
            }
            shown = turn;

            writesAllowed = index.writesAllowed === true;
            renderReplication(replication);
            renderTransactions(transactions);
            listed = {queues: queues.queues || [],
                subscriptions: subscriptions.subscriptions || []};
            renderQueues();
            renderSubscriptions();
            renderBroker(broker);
            remember(turn, broker, listed.queues);
            // First, because a chart cannot be drawn on a page that is not showing yet.
            showView();
            renderCharts();

            trouble = null;
            showProblem();
            showStatus('live', 'Live');
            el('refreshed').textContent = 'as of ' + new Date().toLocaleTimeString();
        } catch (failed) {
            if (failed.status === 401) {
                showStatus('stale', 'Not updating');
                sessionEnded();
                return;
            }
            if (turn < shown) {
                return;
            }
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
            waiting--;
            disableActions(writing);
        }
    }

    /** Which refresh was asked for last, which is on the page, and how many are not answered yet. */
    let asked = 0;
    let shown = 0;
    let waiting = 0;

    /** Nothing, for what this principal may not see; anything else that went wrong still did. */
    function unlessRefused(failed) {
        if (failed.status >= 400 && failed.status < 500 && failed.status !== 401) {
            return null;
        }
        throw failed;
    }

    /** The same for the in-doubt list, which may also have to wait for replicas that are not there. */
    function unlessNotKnown(failed) {
        // No status is no answer in time. If that is the whole broker, the other requests say so.
        return failed.status === 503 || failed.status === 0
                ? {unknown: failed.message} : unlessRefused(failed);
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
            timer = setInterval(() => {
                if (waiting === 0) {
                    refresh();
                }
            }, REFRESH_MILLIS);
        }
    }

    document.addEventListener('visibilitychange', () => {
        if (!opened) {
            return;
        }
        if (!document.hidden) {
            refresh();
        }
        schedule();
    });

    // --------------------------------------------------------------- pages

    /** Shows or takes away the way to a page that is not always worth having. */
    function offer(view, there) {
        document.querySelector('nav a[href="#' + view + '"]').hidden = !there;
    }

    /** The page the address names, or the first one if it names none, or one not on offer. */
    function showView() {
        const links = Array.from(document.querySelectorAll('nav a'));
        let link = links.find((one) => one.hash === location.hash && !one.hidden);
        if (!link) {
            link = links[0];
            // Put right in the address too. Left there, a page that came back on offer would take
            // over from whatever somebody had gone on to read.
            window.history.replaceState(null, '', link.hash);
        }
        const view = link.hash.slice(1);
        links.forEach((one) => {
            if (one === link) {
                one.setAttribute('aria-current', 'page');
            } else {
                one.removeAttribute('aria-current');
            }
        });
        document.querySelectorAll('[data-view]').forEach((section) => {
            section.hidden = section.dataset.view !== view;
        });
        const changed = el('title').textContent !== link.dataset.title;
        el('title').textContent = link.dataset.title;
        return changed;
    }

    window.addEventListener('hashchange', () => {
        if (showView()) {
            // Where a page load would have put it, for whoever is not looking at the screen.
            el('title').focus({preventScroll: true});
            window.scrollTo(0, 0);
            renderCharts();
        }
    });

    window.addEventListener('resize', renderCharts);

    el('queueFilter').addEventListener('input', renderQueues);

    // ----------------------------------------------------------- a new queue

    /** Whether somebody has said where dead letters go, after which the name no longer decides it. */
    let deadLettersChosen = false;

    /** What the broker would choose, shown before it is chosen: there is no changing it afterwards. */
    function suggestDeadLetters() {
        if (!deadLettersChosen) {
            const name = el('defineName').value.trim();
            el('defineDeadLetters').value = name && el('definePersistent').checked
                ? name + '.DLQ' : '';
        }
    }

    function showDefineProblem(text) {
        el('defineProblem').textContent = text;
        el('defineProblem').hidden = text.length === 0;
    }

    el('defineName').addEventListener('input', suggestDeadLetters);
    el('definePersistent').addEventListener('change', suggestDeadLetters);
    el('defineDeadLetters').addEventListener('input', () => {
        deadLettersChosen = true;
    });

    el('newQueue').addEventListener('click', () => {
        el('defineForm').reset();
        deadLettersChosen = false;
        showDefineProblem('');
        el('define').showModal();
        el('defineName').focus();
    });

    el('defineNo').addEventListener('click', () => el('define').close());

    /**
     * Sends every setting, those nobody touched included, so that what is created is what was on the
     * screen.
     *
     * <p>A refusal is shown in the form, which stays as it was filled in. If it was put away before the
     * answer came, the banner has it instead.
     */
    el('defineForm').addEventListener('submit', (event) => {
        event.preventDefault();
        const deadLetters = el('defineDeadLetters').value.trim();
        const settings = {
            persistent: el('definePersistent').checked,
            maxRedelivery: el('defineRedelivery').value,
            maxAbandoned: el('defineAbandoned').value,
            visibilityTimeoutSeconds: el('defineLease').value,
            ...(deadLetters ? {deadLetterQueue: deadLetters} : {noDeadLetterQueue: true})
        };
        showDefineProblem('');
        write('PUT', 'queues/' + encodeURIComponent(el('defineName').value.trim()) + '?'
                + Object.entries(settings).map(([name, value]) =>
                    name + '=' + encodeURIComponent(value)).join('&'),
            () => el('define').close(),
            (failed) => {
                if (!el('define').open) {
                    return false;
                }
                showDefineProblem(failed.status === 0
                    ? failed.message + '; the queue may have been created all the same'
                    : failed.message);
                el('defineName').focus();
                return true;
            });
    });

    // ------------------------------------------------------------ signing in

    /** What the page leaves for its own next load, which could not otherwise say what happened. */
    const NOTE = 'relaymq-note';

    /** A browser told to keep nothing for this site throws at being asked, and that is no reason to
        have nobody sign in. */
    function leaveNote(text) {
        try {
            sessionStorage.setItem(NOTE, text);
        } catch (cause) {
            // Then the form comes up without saying why.
        }
    }

    function takeNote() {
        try {
            const text = sessionStorage.getItem(NOTE);
            sessionStorage.removeItem(NOTE);
            return text;
        } catch (cause) {
            return null;
        }
    }

    let ending = false;

    /**
     * Goes back to the form, by way of a new page.
     *
     * <p>Reloading is what empties this one: whoever signs in next may be somebody else, with less
     * to see, and there is no list of what to clear that somebody would not one day forget to add to.
     *
     * <p>How the last write came out goes with it. Reloading security re-reads the users before the
     * policy, so one with a mistake in the policy ends this session and changes nothing about who may
     * do what, which is the last thing that should look like it worked. And a write still waiting for
     * its answer is waited for: the refresh that follows it comes back here.
     */
    function sessionEnded() {
        if (!ending && !writing) {
            ending = true;
            leaveNote(outcome);
            location.reload();
        }
    }

    function showSignInProblem(text) {
        if (el('signInProblem').textContent === text) {
            // Said again every few seconds while the broker is away, and read out each time.
            return;
        }
        el('signInProblem').textContent = text;
        el('signInProblem').hidden = text.length === 0;
    }

    /** The Basic credential for a name and a password, which are UTF-8 and may be anything at all. */
    function basic(user, password) {
        const encoded = new TextEncoder().encode(user + ':' + password);
        return 'Basic ' + btoa(Array.from(encoded, (byte) => String.fromCharCode(byte)).join(''));
    }

    function showForm(usable) {
        el('signInHost').textContent = location.host;
        el('signIn').hidden = false;
        document.querySelectorAll('#signInForm input, #signInButton').forEach((field) => {
            field.disabled = !usable;
        });
    }

    function showSignIn(session) {
        showForm(session.passwordsAccepted);
        showSignInProblem('');
        if (!session.passwordsAccepted) {
            // Said before anybody types one: refused or not, it would have crossed the network.
            showSignInProblem('This page is not encrypted, so the broker will not accept a password '
                + 'here. Serve the console over TLS to sign in.');
            return;
        }
        const note = takeNote();
        if (note !== null) {
            showSignInProblem(note + 'Your session has ended. Sign in again to carry on.');
        }
        el('user').focus();
    }

    el('signInForm').addEventListener('submit', async (event) => {
        event.preventDefault();
        const button = el('signInButton');
        if (button.disabled) {
            return;
        }
        button.disabled = true;
        button.textContent = 'Signing in\u2026';
        showSignInProblem('');
        try {
            await request('POST', 'session', basic(el('user').value, el('password').value));
            const session = await request('GET', 'session');
            if (session.user === null) {
                throw new ApiError(0, 'the password was right, and this browser did not keep the '
                    + 'sign-in; the console has to be reached over HTTPS, with cookies allowed');
            }
            el('password').value = '';
            open(session);
        } catch (failed) {
            el('password').value = '';
            showSignInProblem(failed.status === 401
                ? 'That user name and password were not accepted.' : failed.message);
            el('password').focus();
        } finally {
            button.disabled = false;
            button.textContent = 'Sign in';
        }
    });

    el('signOut').addEventListener('click', async () => {
        const button = el('signOut');
        button.disabled = true;
        // A refresh answered after this one would otherwise report the session as having run out.
        ending = true;
        try {
            await request('DELETE', 'session');
            location.reload();
        } catch (failed) {
            // Still signed in, and somebody about to walk away has to know it.
            ending = false;
            button.disabled = false;
            refused = 'you are still signed in: ' + failed.message;
            showProblem();
        }
    });

    /** Puts the console itself on the screen, and starts asking. */
    function open(session) {
        el('signIn').hidden = true;
        signInRequired = session.signInRequired;
        openedAs = session.session || '';
        // Somebody else signed in beside this page, so there is no form to say it on.
        refused = takeNote() || null;
        el('account').hidden = session.user === null;
        el('who').textContent = session.user || '';
        el('initial').textContent = (session.user || '').slice(0, 1).toUpperCase();
        el('app').hidden = false;
        opened = true;
        refresh();
        schedule();
    }

    let opened = false;

    async function start() {
        try {
            const session = await request('GET', 'session');
            if (session.signInRequired && session.user === null) {
                showSignIn(session);
            } else {
                open(session);
            }
        } catch (failed) {
            // No answer about signing in either way, so there is nothing to show but that.
            showForm(false);
            showSignInProblem(failed.message + '; trying again');
            setTimeout(start, REFRESH_MILLIS);
        }
    }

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

    start();
})();
