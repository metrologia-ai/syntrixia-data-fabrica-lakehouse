# Syntrixia® DataFabrica™ Lakehouse

**Document:** README.md

**Copyright (c) 2024-2027 Metrologia, LLC. All Rights Reserved.**

**Created:** 2026-11-28

## 0. Solution Overview

Syntrixia® DataFabrica™ Lakehouse is the governed data-storage and analytics layer of the Syntrixia® suite, and this repository gives its baseline solution architecture, to use as a reference architecture for your own plant. It receives the equipment telemetry, detections and enriched records that DataFabrica™ AI lands as raw history, refines them through bronze, silver and gold zones into governed data products on transactional (ACID) tables in an open table format with time-travel queries and metadata-only schema and partition evolution, and serves them through one federated SQL layer to the data mesh dashboard, analytics, model training and AI agents. The product has two layers: the Lakehouse foundation (storage, catalog, refinement, data mesh, query and policy) and the Lakehouse Intelligence layer, the dashboard and real-time serving services of its query domain. The architecture is multitenant and multi-region: every tenant is designed to be protected by three independent layers (catalog access control, a dedicated compute sandbox and row-level security) and has its own storage placement and quota, and a multi-site deployment runs one cluster per region under the same configuration model. Access control and row-level security are decided by one policy engine and applied by the federated SQL layer and the table catalog. Data is published the data mesh way, as data products that carry a contract, quality gates, lineage and entitlement. It is bundled as nine functional domains, each a group of four services on a Kubernetes cluster addressed by a domain-style name such as `tables.<domain>`; the observe domain is the one every suite product shares, and Syntrixia® ObserveSpace™ serves it.

| Capability           | What it does                                                                     |
|:---------------------|:---------------------------------------------------------------------------------|
| Keep                 | Transactional tables in an open table format, bronze, silver and gold zones      |
| Refine               | Batch loading and processing on a schedule, each tenant in its own sandbox       |
| Govern               | Table catalog, metadata management, lineage and a schema registry                |
| Publish              | Data products with a contract, quality gates, versions and entitlement           |
| Serve                | One federated SQL layer, data mesh dashboards and optional real-time serving     |
| Keep data private    | Storage you own, standard SQL; by default no data path to outside services       |
| Serve many tenants   | Three protection layers, per-tenant placement and quota, one cluster per region  |

## 1. DataFabrica™ Lakehouse Architecture

```
   Telemetry    Detections   Enriched     Equipment   Documents
   events       and alerts   records      knowledge   and files
       |           |            |            |          |
       v           v            v            v          v
 +- On-premises: Kubernetes cluster on hardware your organization owns ------------+
 |                                                                                 |
 |  +----------------------------------------------------------+  +------------+   |
 |  | tables.<domain>          transactional tables            |  | access.    |   |
 |  |  Bronze raw  -->  Silver conformed  -->  Gold serving    |<>| <domain>   |   |
 |  +----------------------------------------------------------+  |            |   |
 |           ^                   ^                    ^           | identity   |   |
 |           v                   v                    v           | provider   |   |
 |  +----------------+  +-----------------+  +-----------------+  | (OIDC),    |   |
 |  | refine.<...>   |  | objects.<...>   |  | db.<...>        |  | secrets,   |   |
 |  | batch loading, |  | object store,   |  | relational      |  | policy,    |   |
 |  | processing,    |  | tenant          |  | database, gold  |  | audit      |   |
 |  | scheduling,    |  | placement,      |  | marts, search   |  +------------+   |
 |  | tenant         |  | retention,      |  | index,          |                   |
 |  | sandboxes      |  | backup          |  | pooling         |  +------------+   |
 |  +----------------+  +-----------------+  +-----------------+  | observe.   |   |
 |           ^                   ^                    ^           | <domain>   |   |
 |           v                   v                    v         <>|            |   |
 |  +----------------+  +-----------------+  +-----------------+  | metrics,   |   |
 |  | catalog.<...>  |  | mesh.<...>      |  | query.<...>     |  | logs,      |   |
 |  | table catalog, |  | data contracts, |  | federated SQL,  |  | pipeline   |   |
 |  | metadata       |  | qualification,  |  | views, mesh     |  | alerts,    |   |
 |  | management,    |  | publishing,     |  | dashboard,      |  | dashboards |   |
 |  | lineage,       |  | entitlement     |  | real-time       |  |            |   |
 |  | schema         |  |                 |  | serving         |  |            |   |
 |  | registry       |  |                 |  |                 |  |            |   |
 |  +----------------+  +-----------------+  +-----------------+  +------------+   |
 |                                                                                 |
 +----------------------------------------+----------------------------------------+
                                          |
              +---------------------------+-------------------------+
              v                           v                         v
     Data mesh dashboard      Governed data products     Training and agent
     and reports              over SQL                   data
```

- Control flow: data enters at the top and leaves as governed data products at the bottom.
- Receive: telemetry reaches the bronze zone through three stages that scale separately, all upstream of this product: the collection gateway, a TelemetryConnect™ AI capability; the ingest domain of DataFabrica™ AI, which validates, cleanses, normalizes and enriches each record; and its event backbone, which holds the record in a durable, replayable log. DataFabrica™ AI then performs the raw landing step and writes the records to the bronze zone as received, in micro-batches on a fixed interval.
- Keep: DataFabrica™ Lakehouse receives the landed data, keeps and governs it, compacts it on a schedule, and loads documents and batch files on a schedule.
- Refine: bronze is cleansed and conformed into silver, then aggregated into gold; each tenant's jobs run in that tenant's own compute sandbox.
- Zones: bronze is for forensic drill-down by engineers, silver for analyst detail, gold for dashboards, reports and data products, with one gold schema per industry.
- Catalog: tables are addressed by catalog name, never by storage path, so the catalog is the governance surface.
- Shared services: catalog, mesh and query serve all three zones; db keeps the relational and search data behind them; access and observe cut across every domain, and the observe domain is served by Syntrixia® ObserveSpace™.
- Components: the data mesh dashboard, federated SQL, object store, table catalog, real-time serving, relational database, metadata management, search index, lineage and policy engine.
- Table format and compute: tables are kept in an open table format; batch loading and processing run on a distributed batch engine and are scheduled by a workflow scheduler.
- Scale: the landing step upstream, the refinement jobs in each tenant sandbox, the object store and the federated SQL layer scale independently, so a burst of landed data or a heavy refinement run does not hold up queries.
- Layers: the dashboard and real-time serving services of the query domain form the Lakehouse Intelligence layer of this product (section 2).
- Policy: the policy engine in access is the one decision point for access control and row-level security; query and catalog ask it and apply its answer.
- Independence: any domain can be scaled, upgraded or replaced alone.
- Deployment: everything inside the dashed frame runs at your site.

## 2. DataFabrica™ Lakehouse Components

| Domain             | Role                              | Capability                   | Service name       |
|:-------------------|:----------------------------------|:-----------------------------|:-------------------|
| `tables.<domain>`  | Keep governed, transactional data | Bronze zone (raw)            | `bronze.tables`    |
|                    |                                   | Silver zone (conformed)      | `silver.tables`    |
|                    |                                   | Gold zone (serving)          | `gold.tables`      |
|                    |                                   | Table maintenance            | `maintain.tables`  |
| `objects.<domain>` | Hold the data files               | Object store                 | `store.objects`    |
|                    |                                   | Tenant storage placement     | `place.objects`    |
|                    |                                   | Retention lifecycle          | `retain.objects`   |
|                    |                                   | Off-node backup              | `backup.objects`   |
| `refine.<domain>`  | Turn bronze into silver and gold  | Batch loading and processing | `jobs.refine`      |
|                    |                                   | Pipeline scheduling          | `schedule.refine`  |
|                    |                                   | Tenant sandboxes             | `sandbox.refine`   |
|                    |                                   | Knowledge materialization    | `facts.refine`     |
| `catalog.<domain>` | Govern the data foundation        | Table catalog                | `tables.catalog`   |
|                    |                                   | Metadata management          | `metadata.catalog` |
|                    |                                   | Lineage                      | `lineage.catalog`  |
|                    |                                   | Schema registry              | `schema.catalog`   |
| `mesh.<domain>`    | Publish data products             | Data contracts               | `contracts.mesh`   |
|                    |                                   | Qualification gates          | `qualify.mesh`     |
|                    |                                   | Publishing and versioning    | `publish.mesh`     |
|                    |                                   | Entitlement                  | `entitle.mesh`     |
| `query.<domain>`   | Serve analytics                   | Federated SQL query          | `sql.query`        |
|                    |                                   | Data virtualization          | `views.query`      |
|                    |                                   | Real-time serving            | `serving.query`    |
|                    |                                   | Mesh dashboard               | `dash.query`       |
| `db.<domain>`      | Hold relational and search data   | Relational database          | `relational.db`    |
|                    |                                   | Relational gold marts        | `marts.db`         |
|                    |                                   | Search index                 | `search.db`        |
|                    |                                   | Connection pooling           | `pool.db`          |
| `access.<domain>`  | Identity, secrets, policy         | Identity provider (OIDC)     | `idp.access`       |
|                    |                                   | Secrets manager              | `secrets.access`   |
|                    |                                   | Policy engine                | `policy.access`    |
|                    |                                   | Audit trail                  | `audit.access`     |
| `observe.<domain>` | Watch the lakehouse itself        | Metrics                      | `metrics.observe`  |
|                    |                                   | Logs                         | `logs.observe`     |
|                    |                                   | Pipeline alerts              | `alerts.observe`   |
|                    |                                   | Dashboards                   | `dash.observe`     |

- Domains: each group of four rows is one domain with its four services.
- Rows: the capability on the left, the service name it is addressed by on the right.
- Naming: read as `service.domain.<domain>`, for example `gold.tables.<domain>`.
- Protection layer 1, catalog access control: `tables.catalog` grants access per zone and data domain; without a grant there is no data access.
- Protection layer 2, compute isolation: `sandbox.refine` gives each tenant its own sandbox with its own quotas, network rules and service identity.
- Protection layer 3, row-level security: every row carries a tenant identifier; the row policy is governed in `metadata.catalog`, bound to the tables in `tables.catalog`, decided by `policy.access` and applied by `sql.query`.
- Policy decision point: `policy.access` decides and never applies; `sql.query` asks it whether the operation is allowed and which row filter and column mask apply, then applies the answer; `tables.catalog` asks it for catalog operations, in addition to its own grants.
- Fail closed: the design denies a query that has no policy decision rather than answering it unfiltered; the policy engine is designed to run replicated, so the loss of one node does not stop queries.
- Policy lifecycle: policies are versioned, tested definitions; tenant scopes are synchronized from `idp.access`; decisions are recorded in `audit.access`.
- Independence of layers: each layer works without the other two, so no single misconfiguration exposes another tenant's data.
- Batch loading: `jobs.refine` loads documents and batch files on a schedule; raw records from the event backbone are landed by DataFabrica™ AI, so this product has no landing domain of its own.
- Relational and search data: the relational database keeps catalog and service state and relational copies of gold marts, and the federated SQL layer can query it in place; the search index serves metadata and full-text search.
- Lineage and metadata: pipelines and queries emit lineage events in an open lineage standard; metadata management keeps them with ownership, glossary, classification and quality results.
- Observability: the four observe services are served by Syntrixia® ObserveSpace™, the shared observability plane of the suite: table, query engine, loader and object-storage alerts, bronze ingestion and pipeline health dashboards for each organization, and a lineage dashboard.
- Support services: the services that back the four named ones carry no service name of their own: the object-store gateway behind `store.objects`, the catalog's own database behind `tables.catalog`, the result cache and background workers behind `dash.query`, and the coordination service behind `serving.query`.
- Portability: names describe function, so the same map holds whichever implementation sits behind a service; the tables reach the object store through a standard object-storage interface, so any compatible store can serve `store.objects`.

### 2.1 Lakehouse Intelligence: dashboards and real-time serving

Lakehouse Intelligence is the analytics and dashboard layer of this product, not a separate product. It adds two services to the query domain and owns no source of truth: it reads the bronze, silver and gold tables through the federated SQL layer, gold stays the governed record, and every route is decided by the policy engine under the same tenant scope as any other request. It serves the people of your organization and the agents of your plant, on the same Kubernetes cluster at your site.

```
  Analysts and       Suite portal        Agents               ObserveSpace™
  engineers          embedded            read-only            operations views,
  dashboards, SQL    dashboards          analytics            layer health
        ^                  ^                  ^                     ^
 +- On-premises: Kubernetes cluster on hardware your organization owns ------------+
 | +-----------------------------------------------------------------------------+ |
 | | Lakehouse Intelligence: analytics and dashboard layer                       | |
 | |  +-------------------------+        +-----------------------------+         | |
 | |  | Dashboards  dash.query  |        | Real-time serving           |         | |
 | |  | BI dashboards, ad hoc   |        | serving.query               |         | |
 | |  | SQL, dashboards         |        | indexed, rebuildable copies |         | |
 | |  | embedded in the portal  |        | of selected gold products   |         | |
 | |  +------------+------------+        +--------^----------^---------+         | |
 | +---------------|-----------------------------|----------|----------------------+ |
 |            SQL  |               explicit publication     | optional route       |
 | +---------------v-----------------------------+----------v---------------------+ |
 | | Lakehouse foundation                                                        | |
 | |  Federated SQL --> Medallion tables   Catalog and data    Identity and      | |
 | |  sql.query         bronze, silver,    products            policy            | |
 | |  views.query       gold (governed     tables.catalog,     idp.access,       | |
 | |                    source of truth)   publish.mesh        policy.access     | |
 | +-----------------------------------------------------------------------------+ |
 +---------------------------------------------------------------------------------+
```

- Dashboards: `dash.query` signs users in through the identity provider, maps directory groups to roles on every sign-in, applies tenant row filters keyed on the tenant, business unit, site and facility identifiers in the sign-in claims, and embeds dashboards in the suite portal with short-lived guest tokens; every chart reads through the federated SQL layer, so it is under the same protection layers.
- Dashboard state: dashboard definitions live in the relational database and results are cached in a shared in-memory cache; asynchronous queries run on background workers.
- Real-time serving: `serving.query` is optional; it holds only derived, rebuildable copies of selected gold data products for frequent, selective, high-concurrency queries; a controller manages tables and segments, brokers answer queries, servers hold indexed segments and a coordination service keeps cluster state.
- Explicit publication: a gold data product reaches real-time serving only through a versioned, snapshot-pinned publication; nothing is copied automatically, and every run is recorded in a publication ledger.
- Read-only: real-time serving is never written through SQL; a copy can be dropped and rebuilt from gold at any time.
- Routing by workload: long history, certified reports, audit evidence and model training read gold; frequent, selective live panels may read a fresh projection from real-time serving.
- Freshness: each chart shows the gold snapshot it rests on, the snapshot indexed in real-time serving, the event watermark and the cache time, so a stale copy is never shown as certified current.
- Layer 1, dashboards: roles come from directory groups on every sign-on, and the tenant row filter is keyed on the scope identifiers in the sign-in claims.
- Layer 2, federated SQL and policy: the policy engine decides, the federated SQL layer applies the row filter and column mask, and a query without a decision is denied by design.
- Layer 3, real-time serving: closed to users until tenant isolation tests pass; queries are designed to go through the broker only, direct server access is blocked by network rules, and a missing filter for a new principal or table fails closed.
- Caches: dashboard result caches are separated by security context, so one tenant never receives another tenant's cached chart; this is one of the isolation tests.
- Same scope on every route: the four-level scope (tenant, business unit, site, facility) is applied the same way whether a chart reads gold or a real-time copy; a dashboard filter alone is never the security boundary, because ad hoc SQL could bypass it.

## 3. Integration Architecture

```
  Configuration sources            Controlled rollout               Running cluster
 +--------------------------+     +---------------------------+    +------------------------------+
 | Site deployment values   |--+  | Versioned configuration   |    | One namespace group per      |
 | domain name, storage     |  +->| repository, reviewed      |    | domain:                      |
 | class, replicas,         |  |  | changes                   |    |  tables   objects  refine    |
 | node pools               |  |  +-------------+-------------+    |  catalog  mesh     query     |
 +--------------------------+  |                v                  |  db       access   observe   |
 | Tenant definitions       |--+  +---------------------------+    |                              |
 | tenant id, business unit,|  |  | Validation                |    | Three protection layers:     |
 | site, facility, quotas   |  |  | schema check, policy      |    |  zone grants, tenant sandbox |
 +--------------------------+  |  | check, dry run            |    |  and quota, row security     |
 | Data definitions         |--+  +-------------+-------------+    |                              |
 | schemas, pipelines,      |                   v                  | Applied live:                |
 | contracts, quality rules,|     +---------------------------+    |  schema and partition        |
 | access policies          |     | Packaged rollout          |--->|  evolution, grants, rules    |
 +--------------------------+     | one deployment package    |    |                              |
 | Secrets                  |     | per domain                |    | Applied by rolling restart:  |
 | held in the secrets      |     +---------------------------+    |  capacity, storage, network  |
 | manager, never in files  |------- secret references only ------>|  settings                    |
 +--------------------------+                                      +------------------------------+
```

| Deployment profile | Shape                                         |
|:-------------------|:----------------------------------------------|
| Pilot              | Single site, a few servers, one tenant        |
| Production         | Replicated object store, tenant compute pools |
| Multi-site         | One cluster per region, replicated catalog    |

- Source: site values, tenant definitions and data definitions, including access policies, are kept in a versioned repository.
- Rollout: changes are validated, then rolled out one domain at a time; a real-time serving copy can be dropped and rebuilt from gold at any time.
- Secrets: they stay in the secrets manager and are only referenced.
- Tenants: a tenant is scoped by tenant identifier, then business unit, site and facility; the tenant identifier is the isolation key, and a user sees only the scopes granted to them.
- Policies: access policies are versioned definitions, checked in validation and applied live without a restart; rolling one back is a configuration change.
- Live changes: schema and partition evolution are metadata-only and apply live with no data rewrite, as do grants and quality rules.
- Restart changes: capacity changes roll through restarts.
- Multitenancy: each tenant definition sets its tenant id, its business unit, site and facility scope and its quotas; in the cluster a tenant has its own compute sandbox, storage placement and quota, and the access domain applies identity and policy to every request.
- Multi-region: a multi-site deployment runs one cluster per region under the same configuration model, each with its own object store and tables, and a replicated catalog; the site and facility scope of a tenant ties its data to the region that holds it.
- Scale: the same model scales from a pilot of a few servers to multi-site production.
- Sizing: workload dependent and measured before production; Metrologia can advise.

## 4. License Information

DataFabrica™ Lakehouse keeps every table on storage you own, in an open table format read through standard SQL, so by default your data stays inside your network and is never locked to one vendor; any connector to an outside service is off until you enable it. It is built for manufacturers in semiconductor equipment and parts supply, the defense supply chain, automotive, EV and battery, medical devices, and utilities and power. Syntrixia® is source-available (not open source) under the free Metrologia Syntrixia® License-to-Use. In short (the license text controls):

- Eligibility: 100 to 3000 employees, counted together with all affiliates.
- Free of charge: no license fee; support, maintenance, updates and training only under a separate written agreement.
- On-premises only: run it on hardware you control at your own sites, never on public cloud or any third-party hosting.
- Internal use only: no selling, sublicensing, lending, hosting for others or providing it as a service.
- Modify, but share back: you may modify it for your own use and must give Metrologia your modifications.
- No disclosure: no code or other artifact may be shown to anyone without Metrologia's prior written consent.
- Protect Metrologia's IP: take concrete steps to protect its copyright, trade secrets and other IP.

Full terms and how to apply:

- [Metrologia Syntrixia® License](licenses/METROLOGIA-LICENSE.md)
- [Metrologia Syntrixia® FREE License-to-Use](licenses/METROLOGIA-FREE-LICENSE.md)
- [License request: how to apply](licenses/LICENSE-REQUEST.md)
- [Apply for the FREE License to Use](https://www.metrologia.io/apply_license.html)
- [Contact sales](https://www.metrologia.io/contact_sale.html)
