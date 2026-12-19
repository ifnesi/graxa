# <img src="../docs/favicon.png" alt="" width="40" align="center"> graxa-dlq · Gx DLQ Manager

graxa-dlq is a web app for browsing Kafka dead-letter topics and sending selected
records back to approved input topics. After fixing a route, schema or downstream
issue, an operator retries the original bytes and sees who sent them and where Kafka
wrote them. Every action is recorded in an audit topic. The app cannot edit messages:
for invalid source data, ask the producer to send corrected data.

It was built for [graxa-convert](../graxa-convert/README.md)'s dead-letter queue, but the
header prefixes, reason codes and value format are configured per DLQ, so it can manage
any DLQ whose records carry the source topic, partition and offset in headers.

![Gx DLQ Manager demo: XML arrives on logistics.shipment-events.xml; graxa-convert, a Kafka Streams app, writes Avro; a record it cannot convert lands in graxa.dlq with reason headers; the Gx DLQ Manager filters by reason and source, opens the record (error, original XML, headers) and re-drives it; the copy is back on the XML topic with __dlq.graxa.redrive.* headers, fails again as attempt 2, and every action shows in History and in the graxa.dlq-audit topic](../docs/graxa-dlq-demo.gif)

How a failed message reaches the DLQ and comes back:

![DLQ lifecycle: the graxa-convert Kafka Streams app sends a failing record to the graxa.dlq topic with its source and reason; an operator browses it in the graxa-dlq web app, fixes the cause and re-drives the same bytes to the input topic in one transaction, recorded in the graxa.dlq-audit topic; graxa-convert then converts it or sends it back with the lineage kept](../docs/dlq-lifecycle.svg)

## Terms

| Term | Meaning |
|---|---|
| Source | The topic, partition and offset a DLQ record came from, read from its `__dlq.errors.*` headers |
| Re-drive | Send a DLQ record's key and value, unchanged, back to its source topic |
| Archive | Mark a DLQ record as handled, with an optional note. Archived records cannot be re-driven until unarchived. |
| Pending | Not archived and ready to re-drive: not re-driven and not blocked. With re-drive off, simply neither archived nor re-driven. |
| Blocked | Cannot be re-driven: no source header, a source outside the allow-list, a missing topic or no Write access |
| Re-drives | How many times this exact DLQ record was re-driven |
| Attempt | How many times the message has failed across re-drives ([details](#attempt-deliveries-and-re-drives)) |
| Deliveries | `__dlq.errors.delivery.count`: deliveries of the one failed record before it was dead-lettered |
| Auto-archive | A background sweep that archives untouched messages from a given Attempt on ([details](#auto-archive)) |
| Audit topic | `graxa.dlq-audit`: every re-drive and archive, with who and when. The app keeps no other state. |

## Where to look

| I want to… | Read |
|---|---|
| Try it | [Quick start](#quick-start) |
| Put it behind a login and connect it to Kafka | [Authentication](#authentication), [Kafka permissions](#kafka-permissions) |
| Learn the screens | [Using the screens](#using-the-screens) |
| Know exactly what a re-drive sends | [Browsing and re-drive](#browsing-and-re-drive) |
| Understand Attempt, Deliveries and Re-drives | [Attempt, Deliveries and Re-drives](#attempt-deliveries-and-re-drives) |
| Fix a graxa-convert failure | [Fixing a failed graxa-convert message](#fixing-a-failed-graxa-convert-message) |
| Use it with another DLQ, such as a share group's | [Which headers the app reads](#which-headers-the-app-reads) |
| Configure, build or deploy it | [Configuration](#configuration), [Building the image](#building-the-image), [Deploying](#deploying) |

## Quick start

### Docker Compose (single-user demo)

The repository's `docker compose` stack runs graxa-dlq next to a broker and graxa-convert.
The demo uses the `local` profile: no login, a fixed user name. Open http://localhost:8080/
once `curl http://localhost:8082/actuator/health/readiness` returns `{"status":"UP"}`
(host port 8082: in the Compose stack 8081 is Schema Registry).

> **No login and no Sign out in the demo.** Without a login proxy there is no session to end,
> so the **Sign out** button is hidden (it only appears when `identity.logout-url` is set, see
> [Sign out](#sign-out)). Production always runs behind a login proxy: see
> [People: a login proxy](#people-a-login-proxy).

### On your machine

You need Java 21 and a Kafka cluster; `docker compose up -d broker` from the repository
root is enough. The audit topic and DLQ must exist:

```bash
kafka-topics --bootstrap-server localhost:9092 --create --topic graxa.dlq-audit \
  --partitions 1 --config cleanup.policy=compact,delete --config retention.ms=1209600000
kafka-topics --bootstrap-server localhost:9092 --create --topic graxa.dlq --partitions 1
graxa-dlq/scripts/run-app.sh        # builds the production JAR, then starts it
curl http://127.0.0.1:8081/actuator/health/readiness     # {"status":"UP"} within a minute
```

Open **http://127.0.0.1:8080/**. There is no login locally: the account menu (person icon,
top right) shows the fixed user `local-tester` from [scripts/application-local.yaml](scripts/application-local.yaml),
and there is no **Sign out** button.
Stop it with Ctrl+C.

The script defaults to `GRAXA_KAFKA_BOOTSTRAP_SERVERS=localhost:9092`. For another
cluster, export `GRAXA_KAFKA_*` variables or `GRAXA_KAFKA_CONFIG_FILE` first
([The app towards Kafka](#the-app-towards-kafka)).

If something looks wrong:

| You see | Why | Fix |
|---|---|---|
| **Re-drive is off** banner | empty `allowed-targets` | list the converter's input topics there |
| **No write access** / a banner about ACLs | the app's Kafka principal lacks a permission | [Kafka permissions](#kafka-permissions) |
| `{"status":"OUT_OF_SERVICE"}` for long | Kafka not reachable, or the audit topic is missing | check the bootstrap servers and topics |

The `local` profile requires `graxa-dlq.identity.local-user` and refuses to start when
`KUBERNETES_SERVICE_HOST` is set. A configured local user outside that profile also
stops startup, so a production configuration can never skip the login proxy by accident.

## Authentication

There are **two separate identities**. People never use Kafka credentials, and the app never
uses the person's rights.

| | **People** (the web page) | **The app** (towards Kafka) |
|---|---|---|
| Who | operators, signed in through your identity provider | one technical Kafka principal, not a person |
| How | a **login proxy** in front of the app passes the user name in a trusted header (`X-Forwarded-User`, then `X-Forwarded-Email`); without it the app answers HTTP 403 | any mechanism the Kafka client supports, from `GRAXA_KAFKA_*` |
| What it can do | everyone who passes the proxy can use the page; **their name is recorded** in every re-drive and archive (`__dlq.graxa.redrive.by`, History tab) | the [Kafka permissions](#kafka-permissions) below. No Schema Registry access is needed. |

The app sets `X-Frame-Options: DENY` and `Content-Security-Policy: frame-ancestors 'none'`
on authenticated and rejected requests.

### People: a login proxy

The app trusts the identity headers, so **only the proxy may reach it**. By default it
listens on `127.0.0.1:8080`: run the proxy in the same pod (sidecar) or on the same host.
Bind wider (`SERVER_ADDRESS=0.0.0.0`) only when a network policy guarantees every request
passes the proxy, and make the proxy strip any incoming identity headers. Health probes
use a separate port (8081) that serves nothing else.

Any OpenID Connect provider works through [oauth2-proxy](https://oauth2-proxy.github.io/oauth2-proxy/)
(Keycloak, Microsoft Entra ID, Okta, Google, GitLab…). A sidecar sketch:

```yaml
- name: oauth2-proxy
  image: quay.io/oauth2-proxy/oauth2-proxy:<release>   # pin a release by digest
  args:
    - --http-address=0.0.0.0:4180
    - --upstream=http://127.0.0.1:8080/
    - --provider=oidc
    - --oidc-issuer-url=https://login.example.com/realms/ops   # Keycloak realm, Entra tenant, Okta org…
    - --email-domain=*
    - --allowed-group=kafka-operators                          # who may use the page
    - --pass-user-headers=true                                 # X-Forwarded-User / X-Forwarded-Email
    - --skip-provider-button=true
  env:
    - {name: OAUTH2_PROXY_CLIENT_ID, valueFrom: {secretKeyRef: {name: graxa-dlq-oidc, key: client-id}}}
    - {name: OAUTH2_PROXY_CLIENT_SECRET, valueFrom: {secretKeyRef: {name: graxa-dlq-oidc, key: client-secret}}}
    - {name: OAUTH2_PROXY_COOKIE_SECRET, valueFrom: {secretKeyRef: {name: graxa-dlq-oidc, key: cookie-secret}}}
  ports: [{containerPort: 4180, name: http}]
```

Expose port 4180 through your Service and Ingress, never 8080. Change
`graxa-dlq.identity.user-headers` if your proxy uses other header names
(for example `X-Auth-Request-User`).

**OpenShift** clusters can use the OpenShift OAuth proxy instead: `--upstream=http://127.0.0.1:8080`,
`--openshift-service-account=<sa>` with the OAuth redirect annotation on that ServiceAccount,
and `--openshift-sar` to require a permission, for example
`{"namespace":"<ns>","resource":"services","verb":"get"}`. It passes `X-Forwarded-User`.

### Sign out

People sign in at the proxy, so they also sign out there. Set
`graxa-dlq.identity.logout-url` (environment: `GRAXA_DLQ_IDENTITY_LOGOUT_URL`) to the proxy's
sign-out address and a **Sign out** button appears in the account menu (person icon, top right). It is a plain
link: the proxy clears its session cookie and the next request goes through login again.
Without the setting there is no button.

| Proxy | `logout-url` |
|---|---|
| oauth2-proxy | `/oauth2/sign_out` |
| oauth2-proxy, also ending the identity provider session | `/oauth2/sign_out?rd=<URL-encoded provider logout URL>`, and allow that domain with `--whitelist-domain` |
| OpenShift OAuth proxy | `/oauth/sign_out` |
| Other proxies | their sign-out path, or an absolute `https://` URL |

Example for the oauth2-proxy sidecar above with Keycloak, signing out of Keycloak too:

```yaml
graxa-dlq:
  identity:
    user-headers: [X-Forwarded-User, X-Forwarded-Email]
    logout-url: /oauth2/sign_out?rd=https%3A%2F%2Flogin.example.com%2Frealms%2Fops%2Fprotocol%2Fopenid-connect%2Flogout
```

Without `rd`, the proxy session ends but the identity provider may sign the person straight
back in. Only a path starting with `/` or an `http(s)` URL is accepted: anything else (such as
`javascript:` or `//other.host`) stops the app at startup. The single-user `local` profile has
no login, so leave it unset there.

### The app towards Kafka

Kafka client settings come from `GRAXA_KAFKA_*` variables or a properties file named by
`GRAXA_KAFKA_CONFIG_FILE`, passed to the client unchanged: every mechanism it supports works.
Examples for SASL/PLAIN, SCRAM, OAuth, mTLS and Confluent Cloud, and how to keep secrets in
config providers: [docs/connecting.md](../docs/connecting.md). No Schema Registry settings are
needed.

The app adds its own reading and transaction settings on top (`read_committed`, no
auto-commit, `acks=all`, idempotence, `transactional.id`). Use a separate
`graxa-dlq.transactional-id` for each instance that runs at the same time, or one
fences the other's producer. `graxa-dlq.kafka.principal` (optional) only names the app's
principal in the ACL hints the page shows, for example "No Write ACL for graxa-dlq on …".

### Kafka permissions

Use literal topic ACLs for the configured topics. The transactional ID uses a prefix.
Update the ACLs and configuration together when a route changes.

| Resource | Required permission |
| --- | --- |
| Each configured DLQ | Read and Describe |
| Each allowed input topic | Write and Describe |
| Audit topic | Read, Write and Describe |
| Transactional ID prefix (`graxa-dlq` by default) | Write and Describe |
| Cluster | IdempotentWrite |

Only graxa-dlq should be able to write the audit topic: other principals with Write on a
wildcard could forge history.

**Only the dead-letter writer may write a DLQ topic**: graxa-convert's principal, or Kafka
itself for a share group DLQ. The app trusts `__dlq.errors.topic` to say where a message came
from and cannot check it: the source record may be long gone (retention, compaction), and a
made-up record can name any real offset. Anyone else with Write on a DLQ could plant a
message there and have an operator re-drive it into an allowed input topic. Grant Write on
DLQ topics by literal name, never through a wildcard or prefix shared with other topics. With Confluent Platform or Apache Kafka ACLs:

```bash
P=User:graxa-dlq
kafka-acls --bootstrap-server "$B" --command-config admin.properties --add --allow-principal $P \
  --operation Read --operation Describe --topic graxa.dlq
kafka-acls --bootstrap-server "$B" --command-config admin.properties --add --allow-principal $P \
  --operation Read --operation Write --operation Describe --topic graxa.dlq-audit
kafka-acls --bootstrap-server "$B" --command-config admin.properties --add --allow-principal $P \
  --operation Write --operation Describe --transactional-id graxa-dlq --resource-pattern-type prefixed
kafka-acls --bootstrap-server "$B" --command-config admin.properties --add --allow-principal $P \
  --operation IdempotentWrite --cluster
# Re-drive targets: Write and Describe on each converter input topic.
```

To allow re-drive to another topic, add it to the DLQ's `allowed-targets` **and** give the
app Write on it. The page shows **No write access** until both are in place.

## Using the screens

### Layout

- The **Messages** and **History** tabs sit in the top bar beside **Gx DLQ Manager** and the
  Graxa logo. The highlighted tab uses the full content width. Switching tabs runs a fresh
  search from the first page.
- Both tabs share the DLQ and the date range, and each remembers its own filters for that DLQ.
- The top bar shows the cluster label, so you always see which cluster you are working on,
  and a person icon that opens the **account menu**: who is signed in, **Time zone**,
  **Auto-refresh**, the light/dark theme and, when [`identity.logout-url`](#sign-out) is set,
  **Sign out**. Every setting there is remembered in this browser. The top bar wraps on
  narrow screens.
- Message details open in a drawer on the right. Press Escape to close it.
- While the server handles a request, a spinner blocks clicks in the content area and the
  top progress bar stays visible.

### Filters and searching

- **DLQ topic** switches queues by topic name.
- **Source topic** lists names seen in the configured source header (for example
  `__dlq.errors.topic`) as you scan pages of this DLQ. You can also enter a name directly.
  The list is independent of re-drive permissions.
- **Reason** offers the DLQ's `reasons` setting.
- **Range** before From/To picks a rolling window: **Last 15 min**, **1 h**, **6 h**,
  **24 h**, **7 days** or **30 days**. With a window chosen, every search, refresh and
  auto-refresh moves both From and To to the current time. Editing From or To by hand
  switches to **Custom**: your dates stay as entered and only an untouched To follows the
  current time. Range is shared by both tabs and remembered in this browser; a new browser
  starts at `ui.default-range`.
- **Status** defaults to **All**. **Pending** excludes archived, re-driven and blocked rows.
  **Blocked** includes missing source headers, sources outside the allow-list, missing
  topics and denied writes. **Archived**, **Re-driven** and **Blocked** may overlap. Status
  follows the selection box, and is applied during scanning alongside Reason, so the scan
  limit still applies even if no rows match.
- Changing a dropdown or completing a date and time searches from the first page. Set dates
  in the displayed time zone. **Key contains**, **User** and **Target topic** search one
  second after you stop typing, or immediately on Enter.
- Each new search moves **To** to the current time until you edit it. Your chosen end time
  then stays fixed across searches and tab changes.
- The round arrow (**Refresh**) at the end of the filter bar repeats the search without
  changing a filter and stays on the page you are reading (or the last page, if that one no
  longer exists). Changing a filter or the range starts again at page 1.

### Auto-refresh

**Auto-refresh** in the account menu repeats that search for the open tab every 5 s, 10 s,
30 s, 1 min or 5 min (the choices come from `ui.auto-refresh-options`; default **Off**). It
is one setting for both tabs: only the tab you are looking at refreshes, and your choice is
remembered in this browser. Like **Refresh**, it stays on the page you are reading. To never
undo your work, it **pauses** while rows are selected, the message drawer is open or a
confirmation dialog is open, and resumes on its own once they are cleared or closed. After
**Count more** it stays paused until you press **Refresh** or change the search, so the
extended count is not thrown away. A refresh updates the table in place: sort, column widths
and scroll position stay, and a spinner shows only when it takes a moment. A fixed **To**
time stays fixed, so set none if you want new messages to appear. Each refresh scans the DLQ again (up to `ui.scan-limit` records), so
prefer longer intervals on big queues. An open page with auto-refresh on keeps its session
alive.

### The table

- Messages shows the newest failure first on each page; History shows the newest action
  first. Scroll the History table horizontally to see all columns on narrower screens.
- Click a column heading to sort the current page ascending, then descending. A third click
  clears the saved sort and restores the default order. Each tab remembers its own sort
  across searches, refreshes, tab changes and reloads. Pagination still follows the original
  order; each new page is sorted locally.
- Both tabs show how many entries match (**101-200 of 1,234 messages**) and a pager:
  **Previous**, the page numbers (the first, the last and the pages around the current one),
  **Next** and a **Page** list to jump to any page.
- **Messages** counts the matching DLQ records once per search, reading at most
  `ui.scan-limit` records. When it stops early the total reads **1,234+** and **Count more**
  continues from there. A new search, a refresh or an action counts again; moving between
  pages does not. A page then reads exactly the records the count assigned to it, with no
  limit of its own, so every counted record can be opened.
- **History** filters the audit records the app already holds in memory, so its total is
  always exact and has no scan limit.
- **Destination** shows the output the converter selected (the `target.topic` error header).
  Re-drive sends the original bytes back to the source topic instead.
- Hover over **Re-driven** to see who re-drove the record and when, and over **Archived** for
  the user, time and note.
- With no configured targets, one banner explains why re-drive is off. You can still browse,
  archive and view history, and messages that have neither been archived nor re-driven
  appear as **Pending** in the table, the drawer and the status filter.

### Message details

Click a row to re-read its exact offset. The drawer shows the error, the message and its
grouped headers as text.

- **Pretty** switches between formatted and raw text. With `value-format: auto` (the
  default) it formats XML or JSON, whichever the value is, and shows anything else as is:
  plain text, CSV, Avro or other binary data (a share group DLQ can hold any record). Set
  `xml`, `json` or `text` to force one. XML indentation skips subtrees containing direct
  text, CDATA or `xml:space="preserve"`. XML deeper than 128 levels, malformed input and
  values above the pretty-print limit appear raw with a note.
- Values that are not UTF-8 are never formatted: the drawer shows them as is, keeping
  readable text and escaping only the other bytes, for example `caf\xe9-1006`.
- Opening the drawer sends only the preview for long values. **Show all** loads the complete
  text in the selected view. **Copy** requests the full raw text even when Pretty is selected
  or the preview is truncated. If the browser blocks clipboard access, turn off Pretty,
  choose Show all and copy manually.

### Archive and re-drive

Confirmation and result dialogs identify each message by key, DLQ topic, partition and
offset. **Select all on page** includes greyed-out blocked rows. Archive, Unarchive and
Re-drive are also available in the message drawer, and all use the same page and action
limits.

- **Archive** counts all selected rows. Confirm with an optional plain-text note of up to
  500 characters; a live counter and field error flag oversized notes and prevent
  confirmation until corrected. Already archived rows keep their note.
- **Unarchive** counts only archived rows and asks for confirmation.
- **Re-drive** counts eligible rows that have never been re-driven. If only repeats are
  eligible, the button changes to **Re-drive again** with the repeat count; you must still
  opt in with the checkbox in the dialog. Check **Re-drive again** only to include
  previously re-driven records. The confirmation groups skipped rows by reason and lists
  archived messages with the user and note. Review the destinations before confirming.
- **Archived messages cannot be re-driven**: they are greyed out and skipped, and the drawer
  disables **Re-drive this message**. Unarchive them first.
- A malformed count header skips just that record. The result lists each offset.
- **Unknown outcome.** If the commit throws any exception, including a timeout or
  interruption, the outcome is unknown: the server closes the producer with a one-second
  timeout, and you should check **History**. The affected records stay blocked for re-drive
  (including **Re-drive again**), archive and unarchive until the Kafka transaction timeout
  has elapsed and a fresh audit catch-up succeeds. The server initializes the replacement
  producer before that check. A committed re-drive then requires **Re-drive again**; if no
  action was committed, normal eligibility applies.

### History

History filters by latest action, action time, user and re-drive target. **User** and
**Target topic** offer sorted suggestions from the selected DLQ's audit history across all
pages and dates. Pick a suggestion or type any part of a value; matching ignores case. A
dash means a record has no re-drive destination or copy. Open a row for the original message
or, after expiry, its audit details.

Permissions and retention floors are re-checked in the background every minute
(`access.refresh-interval`); the next search or refresh shows the result. If a check fails,
the banner identifies the affected topics and time. Cached results remain visible and
re-drive is disabled until a successful check.

### Time zone and browser preferences

The time zone initially follows the browser, falling back to `ui.display-zone`. The account
menu lets you change the zone without changing the search instants: the table, banners and
open drawer update without rescanning the DLQ.

The browser remembers its choices in seven cookies: `dlq-tz` (time zone), `dlq-theme`,
`dlq-tab`, `dlq-sort-messages` and `dlq-sort-history` (column ID and direction),
`dlq-auto-refresh` and `dlq-range`. The server reads all of them. They last one year and use
path `/`, `SameSite=Strict`, `Secure` and `HttpOnly`. Chrome keeps them on a local
`http://127.0.0.1` run; browsers that require HTTPS for Secure cookies may discard
preferences there. Clearing a sort deletes its cookie. Invalid sort preferences are ignored.

## Browsing and re-drive

Search uses committed DLQ records and the Kafka timestamp, inclusive of both ends
of the range. Each page scans up to the partition end offsets captured
at the start of that request. The server compares the next timestamp from each
partition and preserves offset order within a partition. It checks the time
range on each record, so a late timestamp cannot hide later offsets with earlier
timestamps. A later page can contain newer messages. The count notes, for each
page, every partition's offset just before the page's first match, and a page
reads from there to the next page's start (or, on the last page, to where
counting stopped). So a page opens at its own records, even when they lie past
`ui.scan-limit` records of non-matching ones, and never shows more than the count
found. Records that arrive after the count, even in a partition it had finished,
wait for the next count (**Refresh**).

All sessions share `ui.consumer-pool-size` browsing consumers and one transactional
producer. Each search or exact read borrows a consumer exclusively. The audit reader
remains separate. Failed clients are replaced on the next use.

The server serializes actions, catches up the audit map, refreshes permissions
and re-reads the selected DLQ offsets. An incomplete access refresh blocks
re-drive. Archive and Unarchive require a successful check of the DLQ and
audit topic only. Expired or otherwise ineligible records are skipped, including targets
that lost Write access since page load. Previously re-driven records require
explicit confirmation. Without both Read and Write on the audit topic, all three
actions are disabled for every DLQ. The results distinguish skipped records from
transaction failures. Eligible records and their audit entries share one
transaction. A failed send, including a late authorization denial, aborts it.

The destination is the source input topic recorded in the error headers, subject
to the configured allow-list. The key and value bytes are unchanged: the app never
decodes them, so Avro, Protobuf or JSON Schema records (with their Schema Registry
framing), plain JSON, text or any other bytes go back exactly as they were, and it needs
no Schema Registry access. A message without the `__dlq.errors.topic` header shows
**Unknown source** and cannot be re-driven: nothing says which topic it came from. Kafka selects
the partition. The timestamp is the current time. The app keeps producer headers,
removes the configured header groups and adds these re-drive headers. For
graxa-convert the removed prefixes are `__dlq.errors.`, `__dlq.graxa.errors.` and `__dlq.graxa.redrive.`.
The new headers all use `__dlq.graxa.redrive.`. The original timestamp comes from
the first available source in the order shown below.

| Suffix | Value |
| --- | --- |
| `count` | The message's Attempt (below) |
| `from` | DLQ topic, partition and offset separated by colons |
| `by` | Signed-in user |
| `at` | Re-drive time in UTC, ISO-8601 |
| `original.timestamp` | Epoch milliseconds from the prior re-drive header, then the error header, then the DLQ record timestamp |

### Attempt, Deliveries and Re-drives

Two counters describe different things, so a message on its second round shows
**Attempt 2** next to **Deliveries 1**:

| Shown as | Header | Counts |
|---|---|---|
| **Deliveries** | `__dlq.errors.delivery.count` | Deliveries of the one record (offset) that failed, before it was dead-lettered. A share group redelivers the same offset up to its limit; graxa-convert does not retry, so it is always 1. A re-drive writes a new record, which starts again. |
| **Attempt** | `__dlq.graxa.redrive.count` (and the audit) | How many times the message has failed across re-drives |

So **Deliveries 1** on both the first failure and its re-driven copy is expected: each failure is
a new record. Only **Attempt** (and `__dlq.graxa.redrive.count`) grows.

To trace a DLQ record back to the original message: `__dlq.errors.topic`, `partition` and
`offset` name the record that failed. If that record carries `__dlq.graxa.redrive.from`, it
was a re-drive of that DLQ record: open it and repeat. For example `graxa.dlq:0:20` →
`logistics.shipment-events.xml` offset 4, re-driven from `graxa.dlq:0:2` → offset 3, the
original.

**Re-drives** counts successful re-drives of this exact DLQ offset, starting
at zero. **Attempt** counts failure generations. It starts at one and is the higher of:

- the incoming re-drive count header plus one, and
- the audited re-drive whose copy is this record's source (`__dlq.errors.topic`,
  `partition`, `offset`), plus one.

The second keeps the count right when whatever dead-letters the copy again drops the
re-drive headers, so auto-archive still ends a re-drive loop. It lasts as long as the
audit keeps the entry (`audit.retention`); after that the header alone counts. Re-driving
the same offset again increments only Re-drives and sends the same outgoing count header.

Messages and the drawer compute Attempt from the DLQ record and the audit whenever
the record is available. A missing count with no audited re-drive means **1**. An unreadable count shows
**Invalid count**. New audit entries store `redrives` and `attempt`. Only
History and its audit-only details show **-** for a missing legacy Attempt.
A prior legacy re-drive shows **1** with a tooltip explaining that the exact
count is unknown. Archive-only entries show **0**. There is no migration.

### Auto-archive

A message that keeps failing after re-drives would otherwise loop: re-drive, fail, back in the
DLQ with a higher **Attempt**. Each DLQ entry has `auto-archive-attempts` (default **5**,
`0` turns it off). In the background, every `auto-archive.interval` (default **1 minute**),
the app reads new records of the DLQ and archives every one whose Attempt is at least
that number **and that nobody has acted on yet**.

It is a sweep, not a check on arrival or on re-drive: a message that reaches the limit stays
**Pending** until the next pass, up to one interval. An operator who re-drives it before then
is acting on it, so the sweep leaves it alone and its next failure arrives with a higher
Attempt. That is deliberate: the limit stops unattended loops and leaves a person free to try
again. Shorten the interval to close the gap; each pass reads only the records that arrived
since the previous one. Because archived messages cannot be re-driven,
the loop stops there and a person decides.

- It is a normal archive: an `ARCHIVE` audit entry by **`graxa-dlq (auto-archive)`** with the
  note `Auto-archived: attempt reached 5`, shown in History and in the **Archived** tooltip.
  It needs no extra ACLs: Read on the DLQ, Read and Write on the audit topic.
- People stay in control. A record with any audit entry (re-driven, archived or unarchived by
  someone) is never auto-archived: the archive itself checks again, so a person who acts while a
  pass is running wins. The sweep also waits until the audit is fully loaded. So **Unarchive**
  followed by **Re-drive** always works for a deliberate retry. The re-driven copy that fails again arrives as a new DLQ record with a higher
  Attempt, and is archived again.
- Records with an unreadable count header are left alone.
- Each pass reads at most `ui.scan-limit` records per DLQ and continues on the next pass. The
  position is kept in memory: after a restart the app reads the DLQ again from its earliest
  retained offset, skipping everything already in the audit. If an archive fails, the position
  is kept and the next pass retries; the log says `Auto-archive dlq=… paused`.
- When the audit entry of an unarchived record expires (`audit.retention`) while the record is
  still in the DLQ, the record counts as untouched again. The sweep only moves forward, so it
  is auto-archived again only if the app restarts and the sweep reads it once more.

## Fixing a failed graxa-convert message

Every record in graxa-convert's DLQ carries the reason it was rejected
(`__dlq.graxa.errors.reason`, the **Reason** filter). Re-drive sends the **same bytes** back to
the original input topic, so it only helps after the cause is fixed. The general flow:
find the messages (filter by reason and time) → open one and read the error → fix the
**producer**, the **route** or the **schema** → re-drive a few → check the output → re-drive
the rest, or **archive** with a note what can't be fixed.

Each reason code, what causes it and where it is fixed (the producer, the route or the
schema) is in [graxa-convert CONFIG.md · DLQ reasons](../graxa-convert/CONFIG.md#dlq-reasons),
with worked examples and the commands to check a fix offline (`validate-routes.sh`,
`dry-run.sh` on the original XML). Schema changes need a graxa-convert restart before
re-driving.

Good to know:
- **Setup problems never reach the DLQ.** A missing topic or schema, or an invalid
  `routes.yaml`, stops graxa-convert instead; messages wait in the input topic.
- **A `default` case** in a split route sends unknown values to a default topic instead of
  `SELECTOR_UNKNOWN`, so fewer DLQ records.
- **Re-drive targets** are the converter's **input** (`from`) topics: keep this DLQ's
  `allowed-targets` equal to them, plus a Write ACL for the app on each. A re-driven
  message is routed again, so a fixed route sends it to the right place.
- **The Reason filter** lists `dlqs[].reasons` from the config. When graxa-convert gets a new
  reason code, add it there.

## Audit and history

The audit topic (`graxa.dlq-audit` by default) needs one
partition and `compact,delete` cleanup. In production use three replicas and a minimum
of two in-sync replicas, with 14 days retention and one-day segments (see [Deploying](#deploying)). The JSON entry records
the DLQ position, original key, failure reason and latest action, user and UTC time.
It retains the last re-drive destination, actor, time and cumulative count alongside
any archive flag, actor, time and optional note. Entries without an action load as re-drives.
New entries store `REDRIVE`, `ARCHIVE` or `UNARCHIVE`. The reader also accepts
the earlier display labels Re-drive, Archive and Unarchive. Binary keys use a `base64:` prefix. The payload stays out of
the audit record and action log.

The audit reader assigns partitions directly, reads committed records from the
beginning and marks the snapshot loaded once it reaches the startup end offsets.
It continues polling without a consumer group or committed offsets. Before each
action the reader catches up to a fresh snapshot. After a successful commit the server updates
the in-memory rows immediately, so duplicate checks and archive changes see the
latest re-drive even before the consumer sees its commit marker. Older offsets
cannot replace that local update. The reader catches up again before UI refresh.

History shows the latest action per `DLQ topic:partition:offset`, newest first,
with the cumulative re-drive count. Another failure creates a new DLQ offset and
a separate row linked by the configured re-drive prefix plus `from`. A tombstone
removes an entry. Keep `audit.retention` equal to the audit topic's `retention.ms`
and at least as long as the longest DLQ retention. The in-memory map also evicts
old entries by latest action time because Kafka retention sends no tombstones.
Audit retention therefore also bounds archive flags. Once the entry expires,
the message loses its archive and re-drive history.

Archive and Unarchive share the re-drive lock and transactional producer. They
write only to the existing audit topic and require no additional ACLs. Each
action logs the user, count and DLQ offsets without the message or note.
Unarchive clears the archive fields and keeps re-drive details. Archiving keeps
earlier re-drive details. The server also refuses to re-drive an archived record
(`Archived: unarchive it before re-driving`), even if the page is stale. History keeps one row per record, so a later
action replaces the previous action shown there.

Every minute (`access.refresh-interval`, in the background, once for the whole app), the app checks the configured
topics and requests the earliest retained offsets for DLQs and targets in one batch. History compares each offset
with its partition's cached floor, without reading target messages. Below the
floor means expired. A missing floor or a target removed from the allow-list
means no access. Availability is an estimate until the next refresh.

## Configuration

[config/application.yaml](config/application.yaml) documents the complete configuration
and is baked into the image as `/app/config/application.yaml`. Override single values with
environment variables using Spring's relaxed names (`GRAXA_DLQ_UI_PAGE_SIZE=50`,
`GRAXA_DLQ_BRANDING_CLUSTER_LABEL=prod`), or mount a complete file in `/config/`
(`SPRING_CONFIG_ADDITIONAL_LOCATION=optional:file:/config/` is set in the image). Kafka
connection settings never go in this file ([The app towards Kafka](#the-app-towards-kafka)).

Each DLQ has its own header prefixes, reasons, display format and allowed input
topics ([Which headers the app reads](#which-headers-the-app-reads)). Keep the allow-list equal to the `from` topics of the converter's `routes.yaml`.
An empty list permits no re-drives. The audit topic, DLQs and allowed targets must be
disjoint. Selection covers one page per action, subject to both `ui.page-size` and
`ui.max-redrive`.

### Which headers the app reads

| Setting | Default | Headers | Needed |
| --- | --- | --- | --- |
| `source-header-prefix` | `__dlq.errors.` | `topic`, `partition`, `offset`: where the record came from and where a re-drive goes; `group` and `delivery.count` shown in the message details | `topic` |
| `error-header-prefix` | none | `reason`, `exception.message`, `exception.stacktrace`, `target.topic`, `original.timestamp` (graxa-convert also writes `exception.class.name` and `timestamp`, which the app does not show) | no |
| `redrive-header-prefix` | `__dlq.graxa.redrive.` | `count`, `from`, `by`, `at`, `original.timestamp`, written on re-drive | no |
| `reasons` | empty | values of the **Reason** filter | no |

The source names are those of Kafka's share group dead-letter queues (Queues for Kafka),
which graxa-convert also writes. So the app can manage a share group DLQ, whose
records carry nothing else, with just a topic and an allow-list:

```yaml
graxa-dlq:
  dlqs:
    - topic: orders.dlq
      allowed-targets: [orders]
```

Without `error-header-prefix` the **Reason** and **Destination** columns, the Reason filter
and the Error section of the message details are hidden; browsing, filters by source and
time, re-drive, archive and the audit trail work as usual. The message details show the
share group and its delivery count.

### Limits in the supplied configuration

| Setting | Value | Effect |
| --- | --- | --- |
| `ui.default-range` | 24 h | Initial search window |
| `ui.page-size` | 100 | Maximum rows on one page |
| `ui.archive-note-limit` | 500 | Maximum characters in a plain-text archive note. |
| `ui.max-redrive` | 500 | Server limit per action. In practice a selection is one page (`ui.page-size`, default 100). |
| `ui.search-debounce-ms` | 1000 | Delay after the last keystroke in text filters. Enter searches immediately. |
| `ui.scan-limit` | 20,000 | Records one Messages count examines before offering **Count more** (pages read only what the count assigned them) |
| `ui.message-display-limit` | 256 KB | Initial value preview |
| `ui.pretty-print-limit` | 1 MB | Larger values stay raw |
| `ui.consumer-pool-size` | 3 | Concurrent browsing and exact reads |
| `dlqs[].auto-archive-attempts` | 5 | [Auto-archive](#auto-archive) untouched messages from this Attempt on; `0` turns it off. |
| `auto-archive.interval` | 1 min | How often the auto-archive sweep runs, for all DLQs; a message can wait up to this long. |
| `ui.auto-refresh-options` | 5 s, 10 s, 30 s, 1 min, 5 min | **Auto-refresh** choices besides Off, each at least 1 s. Remove the short ones to limit load on big queues; `[]` hides the selector. |

## Building the image

Use Java 21. From the repository root, `./gradlew :graxa-dlq:test` needs no cluster.
The build pins Spring Boot 4.2.0, Vaadin Flow 25.4.0 and Kafka clients `8.4.1-ccs`.
`./gradlew -Pvaadin.productionMode=true :graxa-dlq:bootJar` builds
`graxa-dlq/build/libs/graxa-dlq.jar`; the Vaadin plugin builds the frontend and downloads
Node if needed. The version comes from the root `gradle.properties` and shows under the
title in the top bar.

```bash
docker build -f graxa-dlq/Dockerfile -t graxa-dlq:$(sed -n 's/^version=//p' gradle.properties) .
```

The image runs the tests, then starts `java ${JAVA_OPTS} -jar /app/graxa-dlq.jar` as UID
1001 (any non-root UID works, so OpenShift's restricted SCC too). It writes only to `/tmp`,
so it runs with a read-only root filesystem and a `/tmp` tmpfs. Ports: **8080** UI (keep it
behind the login proxy), **8081** health only.

## Deploying

The [Helm chart](../charts/graxa/README.md) does all of this for you: the app, the login
proxy sidecar (oauth2-proxy for any OIDC provider, or the OpenShift OAuth proxy), probes,
Service, Ingress or Route, NetworkPolicy, and your settings in `dlq.config`. You still create
the audit topic, the ACLs and the Secrets.

By hand, a Deployment needs:

- **Containers:** graxa-dlq plus the login proxy sidecar ([People: a login proxy](#people-a-login-proxy)).
  Only the proxy port goes into the Service.
- **Probes:** `GET /actuator/health/liveness` and `GET /actuator/health/readiness` on port
  8081. Readiness stays down until the audit history is loaded and the first access check
  succeeds.
- **Kafka:** `GRAXA_KAFKA_*` variables, or `GRAXA_KAFKA_CONFIG_FILE` pointing at a mounted
  Secret; certificates mounted as files.
- **Config:** your DLQs and allowed targets, as environment overrides or a file in `/config/`.
- **Topics:** the audit topic (one partition, `cleanup.policy=compact,delete`, three
  replicas, `min.insync.replicas=2`, `retention.ms` equal to `audit.retention`) and the
  [ACLs](#kafka-permissions).
- **One replica.** The transactional producer fences any second instance with the same
  `transactional-id`.

Check with `curl <pod>:8081/actuator/health/readiness`, then open the page through the proxy:
the account menu (person icon) shows your user name.

## Roadmap

- **Roles from OIDC groups:** viewer, re-driver and admin, from a groups header set by the
  proxy. Today everyone who passes the proxy may re-drive and archive.
- **Kafka Connect header profile:** read `__connect.errors.*` headers (topic, partition,
  offset, exception class as the reason) so Connect DLQs work without configuration.
- **Built-in OIDC login** (Spring Security) as an alternative to the proxy sidecar.
