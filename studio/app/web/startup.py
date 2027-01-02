"""Studio's start and stop (lifespan): every module's tables, migrations, and the background work that runs while Studio does."""
import asyncio
from contextlib import asynccontextmanager
from .. import (
    agents, apps, dataroles, datagov, endpoints, sqldb, gateway, itemshares, monitoring, observatory, observatory_demo,
    wsevents, alerts, audit, eventkeys, kafkakeys, capacity, folders, gitsync, governance, helplinks, history, insights, jobs, finder,
    nbcomplete, localgit, monitor as mon, openlineage as ol, privatedata, retention, storageuse, lakeviews, mailer, maintenance,
    dataline, marks, needs, shortcuts, subs, tours, triggers, variables, config, connections as cn, crypto, deployments, people, db, approvals,
    mcp_server, modeling, sharing, quality, qualitytemplates, qualityincidents, ml, samples, scorecards, items as itm, pipelines as pl, realtime as rt, recycle,
    reports as rpt, results, semantic, streamrules, services as svc, sparkadvice, streamjobs, tablesecurity, testtraces, tokens,
    udf, livy)


async def _reconcile_superset_roles():
    """Every 10 minutes: Superset dashboard access follows workspace membership even when a
    membership changed outside Studio."""
    while True:
        await asyncio.sleep(600)
        try:
            n = await rpt.reconcile_roles()
            if n:
                print(f"studio: revoked {n} stale Superset workspace role(s)", flush=True)
        except Exception as e:
            print(f"studio: Superset role reconciliation failed: {e!r}", flush=True)
        try:                                                      # (a sign-out or disable Superset missed)
            await rpt.retry_pending()
        except Exception as e:
            print(f"studio: Superset sign-outs again: {e!r}", flush=True)
        try:                                                      # shared tables follow who's in a workspace, too
            await rpt.sync_workspaces()                           # (reports' roles, in case a sync was missed)
        except Exception as e:
            print(f"studio: Superset workspace sync: {e!r}", flush=True)
        try:
            if n := await sharing.reconcile():
                print(f"studio: {n} grant(s) of shared tables brought up to date", flush=True)
        except Exception as e:
            print(f"studio: shared tables: {e!r}", flush=True)
        try:
            from .. import productviews                           # (views of view-based data products, granted to subscribers)
            if n := await productviews.reconcile():
                print(f"studio: {n} grant(s) of data products' views brought up to date", flush=True)
        except Exception as e:
            print(f"studio: data products' views: {e!r}", flush=True)
        try:
            if n := await dataroles.reconcile():
                print(f"studio: {n} grant(s) of data access roles brought up to date", flush=True)
        except Exception as e:
            print(f"studio: data access roles: {e!r}", flush=True)
        try:
            from .. import collab
            await collab.reconcile()                              # (co-editing servers shared with who's in the workspace now)
        except Exception as e:
            print(f"studio: co-editing sharing: {e!r}", flush=True)


async def _governance_reminders():
    """Hourly: certifications that run out soon, or ran out, are mailed to who looks after the table (once each, datagov.remind)."""
    while True:
        await asyncio.sleep(3600)
        try:
            if n := await datagov.remind():
                print(f"studio: {n} certification reminder(s) sent", flush=True)
        except Exception as e:
            print(f"studio: certification reminders: {e!r}", flush=True)


async def _sync_mounted_buckets():
    """Files shortcuts to S3 buckets: new files in the bucket show up (SeaweedFS remote.meta.sync)."""
    while True:
        await asyncio.sleep(900)
        try:
            await shortcuts.sync_all_external()
        except Exception as e:
            print(f"studio: bucket shortcut sync failed: {e!r}", flush=True)


async def _trim():
    """Memory freed in Python goes back to the system now and then (the allocator keeps it otherwise)."""
    import ctypes
    try:
        libc = ctypes.CDLL("libc.so.6")
    except OSError:
        return
    while True:
        await asyncio.sleep(300)
        await asyncio.to_thread(libc.malloc_trim, 0)


@asynccontextmanager
async def lifespan(app):
    from .. import watchdog
    db.init()
    pl.init()
    from .. import runs as _runs
    _runs.init()
    rt.init()
    itm.init()
    cn.init()
    tokens.init()
    livy.init()
    people.init()
    from .. import directory as _directory
    _directory.init()
    samples.init()
    lakeviews.init()
    shortcuts.init()
    sharing.init()
    from .. import handover
    handover.init()
    from .. import forwarding
    forwarding.init()
    from .. import productrules
    productrules.init()
    dataroles.init()
    sqldb.init()
    endpoints.init()
    approvals.init()
    jobs.init()
    folders.init()
    recycle.init()
    mon.init()
    ol.init()
    from .. import nbversions, aiconfig
    nbversions.init()
    aiconfig.init()
    triggers.init()
    mailer.init()
    alerts.init()
    eventkeys.init()
    kafkakeys.init()
    maintenance.init()
    history.init()
    from .. import tablebranch
    tablebranch.init()
    if n := tablebranch.repair():
        print(f"studio: {n} backfill(s) cut off by the restart; their pipelines' schedules are on again", flush=True)
    results.init()
    marks.init()
    datagov.init()
    from .. import wsrequests
    wsrequests.init()
    gateway.init()
    itemshares.init()
    wsevents.init()
    monitoring.init()
    audit.init()
    agents.init()
    variables.init()
    semantic.init()
    modeling.init()
    udf.init()
    apps.init()
    from .. import meaning, aidocs, contracts, aievals, apppackages, dlp, tenant, wslimits
    tenant.init()
    helplinks.init()
    wslimits.init()
    from .. import aitransform, collab, embed, dataflows, eventschema, nbcomments
    aitransform.init()
    eventschema.init()
    nbcomments.init()
    collab.init()
    embed.init()
    dataflows.init()
    dlp.init()
    aievals.init()
    apppackages.init()
    meaning.init()
    aidocs.init()
    contracts.init()
    from .. import products, productsubs, productwarranty
    products.init()
    productsubs.init()
    productwarranty.init()
    from .. import appguides, brands
    appguides.init()
    brands.init()
    deployments.init()
    gitsync.init()
    insights.init()
    capacity.init()
    testtraces.init()
    subs.init()
    quality.init()
    qualitytemplates.init()
    qualityincidents.init()
    scorecards.init()
    streamrules.init()
    tablesecurity.init()
    storageuse.init()
    localgit.init()
    finder.init()
    nbcomplete.init()
    privatedata.init()
    retention.init()
    tours.init()
    streamjobs.init()
    sparkadvice.init()
    db.ensure_indexes()
    n = crypto.migrate()
    if n:
        print(f"studio: encrypted {n} stored secrets", flush=True)
    samples.resume()
    svc.write_opa_data()
    if n := await pl.adopt_identities():
        print(f"studio: registration tokens for {n} workspace identities", flush=True)
    started = []                     # (every task started here: kept, so none is garbage-collected while it runs, and all cancelled at the end)

    def _background(coro, essential: bool = False):
        """A background task; in a restore drill's copy (config.DRILL) only the essential ones run (no schedules, checks,
        scans or syncs: they'd reach out, or eat the drill host's CPU), the rest are left out."""
        if config.DRILL and not essential:
            coro.close()
            done = asyncio.get_running_loop().create_future()
            done.set_result(None)
            return done
        task = asyncio.create_task(coro)
        started.append(task)
        return task
    if config.DRILL:
        print("studio: a restore drill's copy (POLDRIX_DRILL=1): no mail, no background work", flush=True)
    _background(rt.maintain_sinks())
    _background(rt.reconcile_kafka_at_start(), essential=True)    # (the workspaces' Kafka logins, on a new broker too)
    _background(apps.socket_loop(), essential=True)      # (the apps' data: studio.sock on apps-run)
    from .. import edge
    _background(edge.loop(), essential=True)          # (TLS_MODE=http: a route per app address, edge.py)
    _background(triggers.loop())
    from .. import runs
    _background(runs.loop())                # (the run queue: starts runs, watches their containers, fires schedules)
    from ..directory import engine as _directory_engine
    _background(_directory_engine.loop())   # (the directory, and roles from groups: after each change and every minute)
    from .. import approvals as _approvals
    _background(_approvals.loop())          # (paused runs go on once answered or their time is up)
    from .. import platformalerts
    platformalerts.init()
    dataline.init()
    needs.init()
    _background(platformalerts.loop())     # (platform problems mailed to the platform admins)
    from .. import contracts as _contracts
    _background(_contracts.loop())      # (tables with a contract read again; broken ones mailed)
    from .. import aievals as _aievals
    _background(_aievals.loop())         # (after a new version: the AI evals whose prompt changed)
    _background(maintenance.loop())
    _background(subs.loop())
    from .. import productwarranty as _pw
    _background(_pw.loop())                  # (data products' warranties measured every 10 minutes)
    from .. import productdefiner as _pdef
    _background(_pdef.loop())                # (data products' views run as their workspace; subscriptions switched to them: at start, then every 10 minutes)
    _background(quality.loop())
    _background(qualitytemplates.loop())
    _background(qualityincidents.loop())
    _background(privatedata.loop())
    _background(retention.loop())
    _background(localgit.loop())
    _background(_trim())
    _background(storageuse.loop())
    _background(tablesecurity.loop())
    _background(streamrules.loop())
    _background(scorecards.loop())
    _background(_governance_reminders())
    _background(gateway.loop())
    _background(wsevents.loop(), essential=True)
    _background(monitoring.loop())
    observatory_demo.init()                          # (first: the demo agent's name, for what the seed brings back)
    observatory.seed_from_history()                  # (a screen opened right after a restart isn't empty)
    _background(observatory.narrate_loop())
    _background(observatory.load_loop())    # (while a screen is open: containers' CPU as heat)
    _background(observatory_demo.loop())
    _background(recycle.loop())
    _background(sqldb.loop())
    _background(lakeviews.watch_loop())
    _background(audit.loop())
    _background(insights.loop())
    _background(capacity.loop())
    _background(rpt.sync_at_startup(), essential=True)
    _background(ml.retry_deletions())
    _background(_sync_mounted_buckets())
    _background(_reconcile_superset_roles(), essential=True)
    _background(governance.lineage_loop())
    _background(streamjobs.loop())          # (streaming jobs that should run: a new run when theirs ended)
    guard = watchdog.start()                              # (only once everything is set up: a long migration may take its time)
    try:
        async with mcp_server.running():
            yield
    finally:
        if guard:
            guard.stop()
        for task in started:
            task.cancel()
