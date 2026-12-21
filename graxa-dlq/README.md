# <img src="../docs/favicon.png" alt="" width="40" align="center"> graxa-dlq · Gx DLQ Manager

graxa-dlq is a web app for browsing Kafka dead-letter topics and sending selected
records back to approved input topics. After fixing a route, schema or downstream
issue, an operator retries the original bytes and sees who sent them and where Kafka
wrote them. Every action is recorded in an audit topic. The app cannot edit messages:
for invalid source data, ask the producer to send corrected data.

It was built for [graxa-convert](../graxa-convert/README.md)'s dead-letter queue, and reads
the DLQ records of [Kafka share groups](#share-group-dlqs-queues-for-kafka) (Queues for Kafka),
[Kafka Connect](#kafka-connect-dlqs) and [Kafka Streams](#kafka-streams-dlqs) too. It tells
each record's writer from its own headers, so one DLQ topic may hold records of several writers
([DLQ headers](#dlq-headers)); another writer that names the source topic, partition and offset
in headers can be configured.

![Gx DLQ Manager demo: XML arrives on logistics.shipment-events.xml; graxa-convert, a Kafka Streams app, writes Avro; a record it cannot convert lands in graxa.dlq as headers naming the input record and the reason; the Gx DLQ Manager filters by reason and source, opens the record (error, the original XML read from its input topic, headers) and re-drives it; the original is back on the XML topic, fails again and lands as a new DLQ record, the first one shows Re-drives 1, History shows the latest action per DLQ record, and the graxa.dlq-audit topic records each one](../docs/graxa-dlq-demo.gif)

How a failed message reaches the DLQ and comes back:

![DLQ lifecycle: the graxa-convert Kafka Streams app sends a failing record to the graxa.dlq topic with its source and reason; an operator browses it in the graxa-dlq web app, fixes the cause and re-drives the same bytes to the input topic in one transaction, recorded in the graxa.dlq-audit topic; graxa-convert then converts it or sends it back as a new DLQ record](../docs/dlq-lifecycle.svg)

## Terms

| Term | Meaning |
|---|---|
| Writer | Who wrote a DLQ record: graxa, Queues for Kafka, Connect, Kafka Streams or Other, from its headers ([DLQ headers](#dlq-headers)) |
| Source | The topic, partition and offset a DLQ record came from, read from its writer's source headers |
| Re-drive | Send a DLQ record's key and value, unchanged, back to its source topic. For a [record of headers only](#records-of-headers-only) (a share group's, or graxa-convert's by default), the original record read from the source topic. |
| Archive | Mark a DLQ record as handled, with an optional note. Archived records cannot be re-driven until unarchived. |
| Pending | Not archived and ready to re-drive: not re-driven and not blocked. With re-drive off, simply neither archived nor re-driven. |
| Blocked | Cannot be re-driven now; the status says why ([every cause](#filters-and-searching)) |
| Re-drives | How many times this exact DLQ record was re-driven |
| Deliveries | `__dlq.errors.delivery.count` (share groups only): deliveries of the one failed record before it was dead-lettered |
| Audit topic | `graxa.dlq-audit`: every re-drive and archive, with who and when. The app keeps no other state. |

## Where to look

| I want to… | Read |
|---|---|
| Try it | [Quick start](#quick-start) |
| Put it behind a login and connect it to Kafka | [Authentication](#authentication), [Kafka permissions](#kafka-permissions) |
| Learn the screens | [Using the screens](#using-the-screens) |
| Know exactly what a re-drive sends | [Browsing and re-drive](#browsing-and-re-drive) |
| Understand Deliveries and Re-drives | [Deliveries and Re-drives](#deliveries-and-re-drives) |
| Fix a graxa-convert failure | [Fixing a failed graxa-convert message](#fixing-a-failed-graxa-convert-message) |
| Re-drive a DLQ record that holds only headers | [Records of headers only](#records-of-headers-only) |
| Know which DLQ records it reads, and their headers | [DLQ headers](#dlq-headers) |
| Re-drive a share group's (Queues for Kafka) DLQ | [Share group DLQs](#share-group-dlqs-queues-for-kafka) |
| Re-drive Kafka Connect's or Kafka Streams' DLQ | [Kafka Connect DLQs](#kafka-connect-dlqs), [Kafka Streams DLQs](#kafka-streams-dlqs) |
| Upgrade from 0.2 | [Upgrading from 0.2](#upgrading-from-02) |
| Work from a shell, a script or CI | [Command line](#command-line) |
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
  --partitions 1 --config cleanup.policy=compact,delete --config retention.ms=1209600000 \
  --config compression.type=zstd
kafka-topics --bootstrap-server localhost:9092 --create --topic graxa.dlq --partitions 1
graxa-dlq/scripts/run-web.sh        # builds the production JAR, then starts it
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
| What it can do | everyone who passes the proxy can use the page; **their name is recorded** in every re-drive and archive (History tab and audit topic) | the [Kafka permissions](#kafka-permissions) below. No Schema Registry access is needed. |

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
`GRAXA_KAFKA_CONFIG_FILE`. The app passes them to the client, applying its own settings below, so
every authentication mechanism it supports works.
Examples for SASL/PLAIN, SCRAM, OAuth, mTLS and Confluent Cloud, and how to keep secrets in
config providers: [docs/connecting.md](../docs/connecting.md). No Schema Registry settings are
needed.

The app adds its own reading and transaction settings on top (`read_committed`, no
auto-commit, `acks=all`, idempotence, `transactional.id`). **Every writer to one audit
topic uses the same `graxa-dlq.transactional-id`**. A writer initializes its producer (on its
first action, and again after a failure or a fencing) before it reads the audit; that fences
the other writers' producers and aborts their open transaction, so a writer working from a
stale audit can't commit. An action fenced before it committed retries once with a new
producer; fenced again, it fails with "Another graxa-dlq writer is active; retry".

### Kafka permissions

Use literal topic ACLs for the configured topics. The transactional ID uses a prefix.
Update the ACLs and configuration together when a route changes.

| Resource | Required permission |
| --- | --- |
| Each configured DLQ | Read and Describe |
| Each allowed input topic | Write and Describe to re-drive there, and Read to re-drive a record [re-driven from its original](#records-of-headers-only) (a share group's, graxa-convert's of headers only): the app reads the original there. Without Read only those records are blocked (**No read access**); copies still go. Grant all three: any DLQ topic may hold such records |
| Audit topic | Read, Write and Describe |
| Transactional ID prefix (`graxa-dlq` by default) | Write and Describe |
| Cluster | IdempotentWrite |

Only graxa-dlq, and the people allowed to run [`graxa-dlq.sh`](#command-line) `redrive`,
`archive` or `unarchive` with `--execute`, should be able to write the audit topic: other principals with Write
on a wildcard could forge history.

**Only the dead-letter writer may write a DLQ topic**: graxa-convert's principal, the Connect
worker's for a Connect DLQ, the Kafka Streams app's for its own DLQ, or Kafka itself for a
share group DLQ. The app trusts the source headers (such as `__graxa.errors.topic`) to say where a message came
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
# Re-drive targets: Read, Write and Describe on each converter input topic
# (Read: for records re-driven from their original, read there).
```

To allow re-drive to another topic, add it to the DLQ's `allowed-targets` **and** give the
app Read and Write on it. Until then the page shows **Not allowed**
(not in the list), **No write access** (missing Write) or, for a record re-driven from its
original, **No read access** (missing Read).

## Using the screens

### Layout

- The **Messages** and **History** tabs sit in the top bar beside **Gx DLQ Manager** and the
  Graxa logo. The highlighted tab uses the full content width. Switching tabs runs a fresh
  search from the first page.
- Both tabs share the DLQ and the date range, and each remembers its own filters for that DLQ.
- The top bar shows the cluster label, so you always see which cluster you are working on,
  and a person icon that opens the **account menu**: who is signed in, **Time zone**,
  **Auto-refresh**, the light/dark theme, **About** (the version, the build's commit when
  known, the source on GitHub and the licence) and, when [`identity.logout-url`](#sign-out) is set,
  **Sign out**. Every setting there is remembered in this browser. The top bar wraps on
  narrow screens.
- Message details open in a drawer on the right. Press Escape to close it.
- While the server handles a request, a spinner blocks clicks in the content area and the
  top progress bar stays visible.

### Filters and searching

- **DLQ topic** switches queues by topic name.
- **Source topic** lists names seen in the records' source `topic` header (for example
  `__graxa.errors.topic`) as you scan pages of this DLQ. You can also enter a name directly.
  The list is independent of re-drive permissions.
- **Reason** offers the DLQ's `reasons` setting, matched exactly against each record's reason
  (graxa's code, the broker's message): hidden when the list is empty.
- **Range** before From/To picks a rolling window: **Last 15 min**, **1 h**, **6 h**,
  **24 h**, **7 days** or **30 days**. With a window chosen, every search, refresh and
  auto-refresh moves both From and To to the current time. Editing From or To by hand
  switches to **Custom**: your dates stay as entered and only an untouched To follows the
  current time. Range is shared by both tabs and remembered in this browser; a new browser
  starts at `ui.default-range`.
- **Status** defaults to **All**. **Pending** excludes archived, re-driven and blocked rows.
  **Blocked** includes records with several writers' headers or none, missing source headers, sources outside the allow-list, missing
  topics and denied writes, invalid graxa DLQ headers, and for records of headers only invalid
  source references, denied reads and expired originals. **Archived**, **Re-driven** and **Blocked** may overlap. Status
  follows the selection box, and is applied during scanning alongside Reason, so the scan
  limit still applies even if no rows match.
- Changing a dropdown or completing a date and time searches from the first page. Set dates
  in the displayed time zone. **Key contains** (the DLQ record's own key), **User** and **Target topic** search one
  second after you stop typing, or immediately on Enter.
- Each new search moves **To** to the current time until you edit it. Your chosen end time
  then stays fixed across searches and tab changes.
- A search starts exactly at **From**, but reads each partition to its end, because Kafka
  timestamps need not rise with offsets. For a past window on a busy DLQ, set the DLQ's
  `timestamp-tolerance` ([Searching a busy DLQ](#searching-a-busy-dlq)).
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
- **Key** in Messages is the DLQ record's own key, `-` for none (a record of headers only has
  none; its message details show the original's). **Writer** says who wrote the record
  ([DLQ headers](#dlq-headers)).
- Click a column heading to sort the current page ascending, then descending. A third click
  clears the saved sort and restores the default order. Each tab remembers its own sort
  across searches, refreshes, tab changes and reloads. Pagination still follows the original
  order; each new page is sorted locally.
- Both tabs show how many entries match (**101-200 of 1,234 messages**) and a pager:
  **Previous**, the page numbers (the first, the last and the pages around the current one),
  **Next** and a **Page** list to jump to any page.
- The download icon next to the count saves the page you see as CSV
  (`<dlq-topic>-messages-<time>.csv` or `-history-`): its visible columns, in its current
  sort order. Times are ISO-8601 in the time zone you picked, and the full reason is kept. A
  cell that starts with `=`, `+`, `-`, `@`, a tab, a line break or their full-width forms gets a
  leading `'`, so spreadsheets don't run it as a formula. For more than one page, use `graxa-dlq.sh messages --json` or `history --json`.
- **Messages** counts the matching DLQ records once per search, reading at most
  `ui.scan-limit` records. When it stops early the total reads **1,234+** and **Count more**
  continues from there. A new search, a refresh or an action counts again; moving between
  pages does not. A page then reads exactly the records the count assigned to it, with no
  limit of its own, so every counted record can be opened.
- **History** filters the audit records the app already holds in memory, so its total is
  always exact and has no scan limit.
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

Confirmation and result dialogs list the selected messages in a table that scrolls between the
summary and the buttons. **Key** is the DLQ record's own key (`-` for none). **DLQ record** is
the DLQ topic, partition and offset. The results add a
count line (for example `97 re-driven · 2 skipped · 1 failed`), a sortable **Outcome** column
with its **Reason** (**OK** for a success), and the download icon for the table as CSV. **Select all on page** includes greyed-out blocked rows. Archive, Unarchive and
Re-drive are also available in the message drawer, and all use the same page-size limit.

- **Archive** counts all selected rows. Confirm with an optional plain-text note, limited to
  [`ui.archive-note-limit`](#limits-in-the-supplied-configuration) characters (500 by
  default). The field stops at the limit: a longer pasted note is cut.
  The server also rejects a longer note. Already archived rows keep their note.
- **Unarchive** counts only archived rows and asks for confirmation.
- **Re-drive** counts eligible rows that have never been re-driven. If only repeats are
  eligible, the button changes to **Re-drive again** with the repeat count; you must still
  opt in with the checkbox in the dialog. Check **Re-drive again** only to include
  previously re-driven records. The confirmation groups skipped rows by reason, shows each
  row's **Destination** and **Status**, and names who archived a message, with the note.
  Review the destinations before confirming.
- **Archived messages cannot be re-driven**: they are greyed out and skipped, and the drawer
  disables **Re-drive this message**. Unarchive them first.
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
timestamps, unless the DLQ sets `timestamp-tolerance` ([Searching a busy
DLQ](#searching-a-busy-dlq)). A later page can contain newer messages. The count notes, for each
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

The destination is the source input topic recorded in the source headers, subject
to the configured allow-list. The key and value bytes are unchanged: the app never
decodes them, so Avro, Protobuf or JSON Schema records (with their Schema Registry
framing), plain JSON, text or any other bytes go back exactly as they were, and it needs
no Schema Registry access. A message without exactly one source `topic` header (for example
`__graxa.errors.topic`) shows **Unknown source** and cannot be re-driven: nothing says which
topic it came from. A record with several writers' headers (**Several DLQ writers**) or none
(**No DLQ headers**) can be browsed and archived, never re-driven. A record of headers only
needs exactly one valid source `topic`, `partition` and `offset` header, and shows **Invalid
source** otherwise. Kafka selects the partition. The timestamp is the current time. The app
keeps producer headers and removes every DLQ header, whatever the record's writer: those under
`__graxa.errors.`, `__dlq.errors.`, `__connect.errors.`, `__streams.errors.` and the DLQ's own
`source-header-prefix` and `error-header-prefix`. It adds no headers of its own: who re-drove what, and when, is in History and the audit topic. For a
record of headers only the key, value and headers come from the original in the source topic
([Records of headers only](#records-of-headers-only)).

### Deliveries and Re-drives

| Shown as | Source | Counts |
|---|---|---|
| **Deliveries** | `__dlq.errors.delivery.count` | Deliveries of the one record (offset) that failed, before it was dead-lettered. A share group redelivers the same offset up to its limit. Other writers don't write it (graxa-convert does not retry). A re-drive writes a new record, which starts again. |
| **Re-drives** | the audit | Successful re-drives of this DLQ record, starting at zero. Archive-only entries show 0. |

Like a share group, graxa does not count failures across re-drives: a re-driven copy that
fails again is a new DLQ record with its own Deliveries and Re-drives.

## DLQ headers

Each DLQ record names the record that failed in headers, under its writer's prefix. The app
reads the writer from each record, so one DLQ topic may hold records of several writers:

| Writer | Prefix | Reason | Error text | Re-driven from |
|---|---|---|---|---|
| graxa (graxa-convert) | `__graxa.errors.` | `reason` (a [code](../graxa-convert/CONFIG.md#dlq-reasons)) | `message` | the copy, or the original for a [record of headers only](#records-of-headers-only) |
| Queues for Kafka (the broker, KIP-1191) | `__dlq.errors.` | `message` | `message` (shown as the Reason) | the original ([Share group DLQs](#share-group-dlqs-queues-for-kafka)) |
| Connect (KIP-298) | `__connect.errors.` | graxa-smt's code, from `exception.message` ([below](#kafka-connect-dlqs)); none for other failures | `exception.message`, `exception.stacktrace` | the copy ([Kafka Connect DLQs](#kafka-connect-dlqs)) |
| Kafka Streams (KIP-1034) | `__streams.errors.` | none | `message`, `stacktrace` | the copy ([Kafka Streams DLQs](#kafka-streams-dlqs)) |
| Other | the DLQ's `source-header-prefix` | `reason` under `error-header-prefix` | `exception.message`, else `message`; `exception.stacktrace`, else `stacktrace`, under `error-header-prefix` | the copy |

- The drawer's Error section leaves out an error text equal to the Reason, so a Queues for Kafka
  record has none: its `message` shows as the Reason. The command line's `--json` gives both
  `reason` and `error`.
- Every writer's source headers are `topic`, `partition` and `offset`. A re-drive needs exactly
  one `topic` header; a record of headers only also exactly one `partition` and `offset`.
- **Several DLQ writers:** a record with headers of two writers or more (for example a graxa
  record that a Connect sink dead-lettered again) can't say where it came from. **No DLQ
  headers:** a record with none, such as a Connect record without context headers. Both can be
  browsed and archived, never re-driven.
- **Other writers:** set `source-header-prefix` (required) and `error-header-prefix` (optional,
  may be the same) on the DLQ. Neither may be blank or overlap the four built-in prefixes, and
  `error-header-prefix` needs `source-header-prefix`: otherwise the app does not start. Leave
  both out for the built-in writers.
- `reasons` lists the **Reason** filter's values, matched exactly; graxa's codes and the
  broker's messages may share one list.

### Upgrading from 0.2

graxa-convert 0.2 wrote `__dlq.errors.*` and `__dlq.graxa.errors.*`. The 0.3 app reads such a
record as a Queues for Kafka record: no reason code, and re-driven from its original in the
source topic (Read needed, the original retained). Re-drive or archive the old records before
upgrading, or point graxa-convert 0.3 at a new DLQ topic. In the config:

- remove `share-group` (ignored now);
- remove `source-header-prefix` and `error-header-prefix` from every DLQ of the built-in writers,
  including 0.2's `error-header-prefix: "__dlq.graxa.errors."` (alone it stops the start);
- remove `graxa-dlq.kafka.principal` (or `GRAXA_DLQ_KAFKA_PRINCIPAL`): it stops the start;
- grant Read on every allowed target ([Kafka permissions](#kafka-permissions)).

## Fixing a failed graxa-convert message

Every record in graxa-convert's DLQ carries the reason it was rejected
(`__graxa.errors.reason`, the **Reason** filter). Re-drive sends the **same bytes** back to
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
  `allowed-targets` equal to them, plus Read and Write ACLs for the app on each. A re-driven
  message is routed again, so a fixed route sends it to the right place.
- **The Reason filter** lists `dlqs[].reasons` from the config. When graxa-convert gets a new
  reason code, add it there.

## Records of headers only

Like a share group's DLQ (KIP-1191), graxa-convert by default writes a DLQ record without key,
value or producer headers: only the headers that name the input record
([`dlqCopyRecord`](../graxa-convert/CONFIG.md#route-grammar)). For such a record the app shows and
re-drives the **original**, read from the source topic at that offset, and needs Read on each
allowed target as well as Write ([Kafka permissions](#kafka-permissions)).

**Which records are re-driven from their original:** every share group record, since the
broker never copies the producer's headers, even when it copies the key and value
([Share group DLQs](#share-group-dlqs-queues-for-kafka)); and a graxa-convert record
(`__graxa.errors.*`) with no key and no value, a record of headers only. A re-drive sends the graxa record's original from
the source topic if it carries the input timestamp in `__graxa.errors.original.timestamp`
(exactly one valid header, else **Invalid DLQ headers**: blocked, archiving still works). Any
other graxa record is a copy (`dlqCopyRecord: true`), re-driven as it is. There is no header
that says which kind a record is, so a copy of an input with no key and no value is treated as
headers only: the same bytes are re-driven from the input, which needs Read there and the input
retained. Kafka Connect's, Kafka Streams' and other writers' records are always copies. A record
of headers only (and a share group record the broker didn't copy) has no key of its own: **Key**
shows `-`, **Source** names its original, and the message details show the original's key. Counting and browsing never read the source
topics; the details, `messages --json` and a re-drive do.

A record whose original can't be used is shown with the reason, and a re-drive skips only that
record: **No read access**, **Original expired** (below the source's retained offsets),
**Invalid source** (a missing, repeated or malformed reference), not found at a retained offset
(for example compacted away), or **Not the original** (a graxa record whose original has
another timestamp: the topic was recreated and the offset reused). An error while reading a
source topic fails only the records whose original is there, with that error (`graxa-dlq.sh`
exits with its code); the other records of the same batch, copies included, still go.

Things to know:

- **Originals expire with the source topic.** Keep the input topics at least as long as
  failures can wait, or set `dlqCopyRecord: true` in graxa-convert.
- **Compaction** can remove an original before its retention ends.

## Share group DLQs (Queues for Kafka)

A share group (Queues for Kafka, KIP-932) can send the records its consumers reject, or that
fail their final delivery, to a dead-letter queue (KIP-1191). Configure the DLQ with a topic
and an allow-list; the app knows the broker's records by their `__dlq.errors.*` headers:

```yaml
graxa-dlq:
  dlqs:
    - topic: dlq.orders
      allowed-targets: [orders]
```

The broker writes six UTF-8 headers to each record it dead-letters: `__dlq.errors.topic`,
`partition` and `offset` (the record that failed), `group`, `delivery.count` and `message`.
It drops the original's headers, and copies its key and value only with
`errors.deadletterqueue.copy.record.enable=true`. So every share group record is treated as
[headers only](#records-of-headers-only): the app shows and re-drives the
**original**. A share group's record carries no input timestamp, so it has no "Not the
original" check.

The **Reason** column shows the broker's `__dlq.errors.message` (`Offset rejected by client.` or
`Offset delivery count exceeded the threshold.`). List those two in `reasons` to filter on them;
with no `reasons` the Reason filter is hidden. The message details show the share group and its
delivery count. The broker writes the DLQ record without the original's key unless it copies
the record, so **Key** shows `-` for most: **Source** names each original. The message details
show the original's key, and History shows it once the record is re-driven (an entry for a
header-only record that was only archived has no key).

Things to know about share group DLQs:

- **Originals expire with the source topic.** Once retention has removed the original from the
  source topic, its DLQ record can no longer be re-driven, even if the broker copied the value.
- **Rare duplicates.** The broker may write the same failure to the DLQ twice (KIP-1191). Both
  records show the same original; re-drive one and archive the other.

Try it: [queues-for-kafka/](../queues-for-kafka/README.md) runs a share group with a DLQ and this
app in Docker; its [Notes](../queues-for-kafka/README.md#notes) list the broker and group settings
a share group DLQ needs.

## Kafka Connect DLQs

A sink connector sends records it can't process to a DLQ with:

```properties
errors.tolerance=all
errors.deadletterqueue.topic.name=connect.dlq
errors.deadletterqueue.context.headers.enable=true
# Only on a single-broker cluster
errors.deadletterqueue.topic.replication.factor=1
```

The context headers (`__connect.errors.*`) are what the app reads: without them a record has
**No DLQ headers** and can't be re-driven. Connect writes a full copy of the record, which the
app re-drives as it is, without the context headers. The drawer shows the exception message and
stack trace.

Connect writes no reason header. For a [graxa-smt](../graxa-smt/README.md#errors) failure the
**Reason** is its code, which starts the exception message (`FIELD_MISSING: ...`): when the
record failed in a transformation (`stage` `TRANSFORMATION`) with a `DataException` whose message
starts with one of graxa-smt's seven codes and `": "`, thrown by graxa-smt itself (the first frame
of its stack trace is `io.graxa.convert.ConvertXml.apply`). Any other Connect record has no
reason. List the seven codes in the DLQ's `reasons` to filter on them, as
[scripts/application-local.yaml](scripts/application-local.yaml) does.

- **What reaches the DLQ:** converter and transform failures (graxa-smt's included), and the
  connector's own failures only where it reports them to Connect. Source connectors have no DLQ.
- **Duplicates:** after a task restart Connect may dead-letter the same record again. Re-drive
  one and archive the other.
- [examples/connect/connectors/http-logistics.json](../examples/connect/connectors/http-logistics.json)
  is configured this way, and the `connect.dlq` entry of
  [scripts/application-local.yaml](scripts/application-local.yaml) reads its DLQ.

## Kafka Streams DLQs

A Kafka Streams app (KIP-1034) sends the records its exception handlers fail to
the topic in `errors.dead.letter.queue.topic.name`. Each is a copy of the record with
`__streams.errors.*` headers: `topic`, `partition`, `offset`, `exception`, `message` and
`stacktrace`. The app re-drives the copy as it is, without those headers; there is no reason
code. graxa-convert writes its own `__graxa.errors.*` records instead.

## Audit and history

The audit topic (`graxa.dlq-audit` by default) needs one
partition and `compact,delete` cleanup. In production use three replicas and a minimum
of two in-sync replicas, with 14 days retention and one-day segments (see [Deploying](#deploying)).
Set `compression.type=zstd` on it: the web app and every command read the whole topic when they
start. The gain grows with the records per action: in a simulation of 2,000 actions of 1 to 25
records each, written by the app, each action that wrote entries was one compressed batch and the topic was 6.6 times
smaller (8.7 MB to 1.3 MB for 25,708 entries, commit markers included) and loaded about a third
faster on a local broker; an action on one record compressed 1.25 times, one on 25 records 9.3 times. The broker compresses what
the app writes, so no client setting is needed. The JSON entry records
the DLQ position, original key, failure reason and latest action, user and UTC time.
It retains the last re-drive destination, actor, time and cumulative count alongside
any archive flag, actor, time and optional note. The action is stored as `REDRIVE`, `ARCHIVE`
or `UNARCHIVE`. Binary keys use a `base64:` prefix. The payload stays out of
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
a separate, unlinked row. A tombstone
removes an entry. Keep `audit.retention` equal to the audit topic's `retention.ms`
and at least as long as the longest DLQ retention. The in-memory map also evicts
old entries by latest action time because Kafka retention sends no tombstones.
Audit retention therefore also bounds archive flags. Once the entry expires,
the message loses its archived status, its Re-drives count and its History row.

Archive and Unarchive share the re-drive lock and transactional producer. They
write only to the existing audit topic and require no additional ACLs. Each
action logs the user, count and DLQ offsets without the message or note.
Unarchive clears the archive fields and keeps re-drive details. Archiving keeps
earlier re-drive details. The server also refuses to re-drive an archived record
(`Archived: unarchive it before re-driving`), even if the page is stale.

Every minute (`access.refresh-interval`, in the background, once for the whole app), the app checks the configured
topics and requests the earliest retained offsets for DLQs and targets in one batch. History compares each offset
with its partition's cached floor, without reading target messages. Below the
floor means expired. A missing floor or a target removed from the allow-list
means no access. Availability is an estimate until the next refresh.

## Command line

`graxa-dlq.sh` does what the page does from a shell, a script or a CI job: list messages and
History, re-drive, archive and unarchive. It runs the app's own code from the same jar (no web
server, no login proxy), and Kafka's authentication and ACLs are its only access control.

![Gx DLQ Manager command line demo: graxa-dlq.sh --help lists every command and option, the configuration sources and the exit codes; client.properties says where Kafka is and application.yaml configures the DLQ; in the Queues for Kafka demo a chef rejects one order and releases another until the delivery limit, so the broker dead-letters both; messages lists both DLQ records with the broker's reason and the web UI's status, then filters them by reason; redrive is a dry run; archive marks one record with a note, as alice; redrive --execute re-drives the other and skips the archived one; the chef gets the order again; history shows the archive and the re-drive, who did them and where Kafka wrote the copy](../docs/qfk-cli-demo.gif)

```bash
graxa-dlq.sh <command> [options]    # scripts/graxa-dlq.sh here; on PATH in the image
graxa-dlq.sh --help                 # every command and option, the configuration sources, the exit codes
graxa-dlq.sh <command> --help       # one command's options
```

| Command | What it does |
| --- | --- |
| `messages` | A DLQ's records in time order, with the page's status, key, writer, reason, source and re-drives. Filters: `--last 15m` or `--from` / `--to`, `--status pending\|archived\|redriven\|blocked`, `--reason`, `--source-topic`, `--key` (the DLQ record's key); `--max` |
| `history` | The latest action per DLQ record, newest first. Filters: the time window, `--user`, `--target-topic`, `--action redrive\|archive\|unarchive`; `--max` |
| `redrive` | Re-drives the records named by `--offsets 0:12,0:15` (find them with `messages`); `--again` includes records re-driven before |
| `archive` | Archives the records named by `--offsets`, with an optional `--note` |
| `unarchive` | Unarchives the records named by `--offsets`: clears the archive flag and note, keeps the re-drive details |

- **A dry run by default.** `redrive`, `archive` and `unarchive` print what they would do to each record, and
  why one would be skipped, and write nothing. `--execute` acts, in batches of `ui.page-size`,
  each one transaction. The first batch with a failed or unknown record ends the run, and the
  records after it are listed as not attempted. Rerunning without `--again` skips the records
  already re-driven, as long as their audit entries are retained; archived ones are always skipped.
- **Output:** a table on stdout, or `--json` for JSON Lines. `messages --json` gives each record's
  key, value and headers (UTF-8 text, else `base64:`), its writer, status, the audit entry and, for a
  record of headers only, the original or why it is unavailable. Notes, warnings and the summary go to stderr.
- **Kafka:** `--command-config <file>`, client properties as for Kafka's tools
  (`bootstrap.servers`, credentials; [config providers](../docs/connecting.md) work, so secrets
  can stay in another file). Without it, `GRAXA_KAFKA_CONFIG_FILE` and the `GRAXA_KAFKA_*` variables, as for the app.
  `--bootstrap-server` overrides `bootstrap.servers`. Never put credentials on the command line.
- **Settings:** `--config <file>`, the web app's `application.yaml`, over the defaults
  (`config/application.yaml`); `--dlq <topic>` when it configures several DLQs. `GRAXA_DLQ_*`
  variables override both, as for the app.
- **Launcher:** outside the image it needs JDK 21, and in the repository it builds the jar first
  (`GRAXA_SKIP_BUILD` set to any nonempty value, even `0`, skips that). `JAVA_OPTS` passes JVM options.
- **Writing needs the app's settings.** `--execute` requires `--config`, so the command line
  writes the app's audit topic with its `transactional-id`. Each writer fences the other before
  it reads the audit ([The app towards Kafka](#the-app-towards-kafka)), so neither overwrites the
  other; an action on the page at the same moment may fail once with "Another graxa-dlq writer
  is active; retry".
- **Who acted:** the audit and History show `cli:<OS user>`, or `--user <name>`. The name is not
  checked. Where the OS user has no name (a container's), `--execute` needs `--user`.
- **Permissions** are your Kafka principal's: `messages` needs Read on the DLQ and the audit topic,
  `history` Read on the audit topic, and a dry run only Read (it still reports each record as
  the target ACLs would treat it). `--execute` also needs Write on the
  audit topic and the transactional ID, and `redrive` the target ACLs the app needs
  ([Kafka permissions](#kafka-permissions)). Whoever can write the audit topic can write
  anything there, so grant that only to people trusted to act as the app.

Exit codes: **0** done, including records skipped for another reason than a permission; **1** a
record failed or its outcome is unknown (check `history` before acting again: `--again` could
re-drive a copy that was already committed); **2** a usage or configuration error, or a record
skipped or failed for a missing permission, in a dry run too; **3** Kafka unreachable or another
failure.

```bash
export GRAXA_KAFKA_CONFIG_FILE=client.properties   # instead of --command-config client.properties each time
graxa-dlq.sh messages --config app.yaml --status pending --last 1h
graxa-dlq.sh redrive  --config app.yaml --offsets 0:12,0:15                       # dry run
graxa-dlq.sh redrive  --config app.yaml --offsets 0:12,0:15 --execute --user alice
graxa-dlq.sh archive  --config app.yaml --offsets 0:16 --note "sent twice" --execute
graxa-dlq.sh unarchive --config app.yaml --offsets 0:16 --execute
graxa-dlq.sh history  --config app.yaml --action redrive --json
```

In the Docker Compose demo, the app's container has it: `docker compose exec graxa-dlq
graxa-dlq.sh messages --config /config/application.yaml --dlq graxa.dlq` (its configuration has
two DLQs).

## Configuration

[config/application.yaml](config/application.yaml) documents the complete configuration
and is baked into the image as `/app/config/application.yaml`. Override single values with
environment variables using Spring's relaxed names (`GRAXA_DLQ_UI_PAGE_SIZE=50`,
`GRAXA_DLQ_BRANDING_CLUSTER_LABEL=prod`), or mount a complete file in `/config/`
(`SPRING_CONFIG_ADDITIONAL_LOCATION=optional:file:/config/` is set in the image). Kafka
connection settings never go in this file ([The app towards Kafka](#the-app-towards-kafka)).

Each DLQ has its own reasons, display format and allowed input topics, and the header
prefixes of one other writer if needed ([DLQ headers](#dlq-headers)). For graxa-convert's DLQ,
keep the allow-list equal to the `from` topics of its `routes.yaml`.
An empty list permits no re-drives. The audit topic, DLQs and allowed targets must be
disjoint. Selection covers one page per action (`ui.page-size`).

### Searching a busy DLQ

A search starts each partition at its first record stamped at or after **From**. It can't stop
at **To** the same way: a producer stamps a record when it creates it, so a record written later
can carry an earlier time. By default a search therefore reads each partition to its end, and
for a window in the past those later records fill `ui.scan-limit` ("Counted up to ...") although
none of them can match.

`timestamp-tolerance` on a DLQ (for example `5m`) bounds that: each partition is read up to its
first record stamped after **To** plus the tolerance. The bound is fixed when the count starts,
so **Count more** never reads past it. When it stops a partition before its end, the page (under
the count) and `graxa-dlq.sh messages` (on stderr) say so.

- **The limit:** a record in the window written after a record stamped past **To** plus the
  tolerance is not counted. A record written late but stamped less than the tolerance before
  the records around it is counted. A window that follows the current time (a **Last ...**
  range, an untouched **To**, `--last`, or no `--to`) is never bounded.
- **Set it only where every writer on the topic stamps records about when it writes them:**
  graxa-convert stamps the failure time, and a share group's broker the time it dead-letters
  the record.
- **Never on a topic holding Kafka Connect's, Kafka Streams' or other writers' records** (or
  records with no DLQ headers): they can keep the original record's timestamp, so a backlog or
  a replay dead-letters records stamped any time before.
- Unset (the default) reads to the end, exactly. `0` is a bound: no record may be older than
  the one before it. A negative value stops the start.

### Limits in the supplied configuration

| Setting | Value | Effect |
| --- | --- | --- |
| `ui.default-range` | 24 h | Initial search window |
| `ui.page-size` | 100 | Maximum rows on one page, and so per action |
| `ui.archive-note-limit` | 500 | Maximum characters in a plain-text archive note. |
| `ui.search-debounce-ms` | 1000 | Delay after the last keystroke in text filters. Enter searches immediately. |
| `ui.scan-limit` | 20,000 | Records one Messages count examines before offering **Count more** (pages read only what the count assigned them) |
| `ui.message-display-limit` | 256 KB | Initial value preview |
| `ui.pretty-print-limit` | 1 MB | Larger values stay raw |
| `ui.consumer-pool-size` | 3 | Concurrent browsing and exact reads |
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
- **Topics:** the audit topic (one partition, `cleanup.policy=compact,delete`, `compression.type=zstd`, three
  replicas, `min.insync.replicas=2`, `retention.ms` equal to `audit.retention`) and the
  [ACLs](#kafka-permissions).
- **One replica.** A second one, with the same `transactional-id` as it must have, would
  fence the first each time it starts a producer, and actions run at the same time can fail and
  need a retry.

Check with `curl <pod>:8081/actuator/health/readiness`, then open the page through the proxy:
the account menu (person icon) shows your user name.

## Roadmap

- **Roles from OIDC groups:** viewer, re-driver and admin, from a groups header set by the
  proxy. Today everyone who passes the proxy may re-drive and archive.
- **Built-in OIDC login** (Spring Security) as an alternative to the proxy sidecar.
