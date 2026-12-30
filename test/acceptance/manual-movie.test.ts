import { expect, test } from "bun:test";
import { moviesRouter, movieRequestsRouter } from "../../src/rpc/movies-router";
import { fixtureMovie } from "../fixtures/movie-services";
import { addressFor, configureDelivery, drainDeliveries, fixture } from "../fixtures/notifications";
import { rpcContext, rpcToken } from "../fixtures/rpc";

test("an explicit selection replaces only an empty movie search and serves both viewers", async () => {
  const f=await fixture();
  try {
    const {repo,film,db}=f;
    const first=f.user("first"), second=f.user("second");
    configureDelivery(repo,[first,second]);
    const actor = (id:number)=> rpcContext(repo,rpcToken(repo,id),{movieServices:film.services});
    const owner=actor(first.id), viewer=actor(second.id);
    const subject={tmdbId:fixtureMovie.tmdbId};
    const request=(await owner.execute(moviesRouter.routes.request,subject)).request;
    const joined=(await viewer.execute(moviesRouter.routes.request,subject)).request;
    expect(joined.acquisition?.id).toBe(request.acquisition!.id);
    const id="acquisition:movie:"+request.acquisition!.id;
    await f.run(()=>repo.operations.get(id)?.status==="waiting");
    expect(JSON.parse(repo.operations.get(id)!.state_json!)).toMatchObject({wake:"retry"});
    film.addOffer("automatic",1920);
    const manual=film.addOffer("chosen",1280);
    const requestId=joined.id;
    const {searchId,results}=await viewer.execute(movieRequestsRouter.routes.searchReleases,{requestId});
    const resultIndex=results.findIndex(r=>r.title===manual.title);
    const select=(index=resultIndex)=>viewer.execute(movieRequestsRouter.routes.selectRelease,{requestId,searchId,resultIndex:index});
    expect(resultIndex).toBeGreaterThanOrEqual(0);
    // The same idle timer cannot stand in for an unpinned empty search
    // when the provider is cooling down or a previous choice is locked.
    const state=repo.operations.get(id)!.state_json!;
    db.run("UPDATE operations SET state_json=json_set(state_json,'$.searchHold',?) WHERE id=?",[Date.now()+60_000,id]);
    await expect(select()).rejects.toThrow("already in progress");
    db.run("UPDATE operations SET state_json=json_set(?,'$.turn',-1) WHERE id=?",[state,id]);
    expect(repo.operations.signalSearch(id)).toBe(0);
    await expect(select()).rejects.toThrow("already in progress");
    db.run("UPDATE operations SET state_json=? WHERE id=?",[state,id]);
    const prior="movie:"+request.acquisition!.id;
    db.run("UPDATE lifecycle_acquisitions SET decision_json=? WHERE id=?",[JSON.stringify({manualOffer:manual}),prior]);
    await expect(select(1-resultIndex)).rejects.toThrow("already in progress");
    db.run("UPDATE lifecycle_acquisitions SET decision_json=NULL WHERE id=?",[prior]);
    expect(repo.operations.get(id)).toMatchObject({status:"waiting",state_json:state});
    expect(film.stats.snatches).toBe(0);
    const selected=(await select()).request;
    expect(selected.acquisition!.id).not.toBe(request.acquisition!.id);
    expect(repo.operations.get(id)?.status).toBe("cancelled");
    expect(db.query("SELECT status FROM lifecycle_acquisitions ORDER BY rowid").values()).toEqual([["cancelled"],["open"]]);
    await expect(select(1-resultIndex)).rejects.toThrow("already in progress");
    await f.run(()=>film.stats.snatches===1);
    await expect(select(1-resultIndex)).rejects.toThrow("already in progress");
    await f.run();
    expect(db.query("SELECT offer_key FROM lifecycle_transfers").values()).toEqual([[manual.key]]);
    expect(film.stats.snatches).toBe(1);
    expect((await owner.execute(movieRequestsRouter.routes.get,{requestId: request.id})).request.available).toBe(true);
    expect((await viewer.execute(movieRequestsRouter.routes.get,{requestId})).request.available).toBe(true);
    expect((await drainDeliveries(repo,3)).emails.map(m=>m.to[0]).sort()).toEqual([addressFor(first),addressFor(second)].sort());
  } finally { await f.close(); }
});
