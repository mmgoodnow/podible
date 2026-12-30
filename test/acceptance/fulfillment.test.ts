import { forMovieAdmission } from "../fixtures/inputs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { expect, test } from "bun:test";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { deliverNextNotification } from "../../src/notifications/delivery";
import { fixture, movie, configureDelivery, drainDeliveries, addressFor } from "../fixtures/notifications";

test("first availability and a separate 4K request notify once, upgrades and dry runs stay silent", async () => {
  const f = await fixture();
  const {repo,db} = f;
  try {
    const owner = f.user("owner"), other = f.user("other"), muted = f.user("muted");
    configureDelivery(repo,[owner,other]);
    const ordinary = repo.movies.request(owner.id,movie,policy);
    repo.movies.request(other.id,movie,policy);
    repo.movies.request(muted.id,movie,policy);
    repo.movies.request(owner.id,movie,policy);
    const publish = async (targetId:number, height:number, upgrade=false) => {
      const prior = repo.movies.target(targetId)!.active_version_id;
      const title = repo.movies.movie(repo.movies.target(targetId)!.movie_id)!;
      f.film.clearOffers();
      f.film.addOffer("release-"+targetId+"-"+height, height*16/9, false, undefined,
        [title.title, title.year, height+"p", "WEB"].join(" "));
      queueMovieAcquisition(forMovieAdmission(repo), targetId, upgrade ? "upgrade" : "initial");
      await f.run();
      const current = repo.movies.target(targetId)!.active_version_id;
      expect(current).not.toBeNull();
      expect(current).not.toBe(prior);
      expect(repo.movies.version(current!)!.facts.height).toBe(height);
    };
    await publish(ordinary.targetId,720);
    expect((await drainDeliveries(repo,3)).emails.map(m => m.to[0]).sort()).toEqual([owner,other].map(addressFor).sort());
    await publish(ordinary.targetId,1080,true);
    await drainDeliveries(repo,0);
    const uhd = repo.movies.request(other.id,movie,{...policy,tiers:[{source:"web",resolution:2160}]});
    await publish(uhd.targetId,2160);
    const {emails} = await drainDeliveries(repo,2);
    expect(emails.map(m => m.to)).toEqual([[addressFor(other)]]);
    expect(emails[0]?.subject).toContain("4K");

    configureDelivery(repo,[owner],"dry-run");
    await publish(repo.movies.request(owner.id,{...movie,tmdbId:407,title:"Dry Run Film",originalTitle:"Dry Run Film"},policy).targetId,1080);
    configureDelivery(repo,[owner]);
    await drainDeliveries(repo,0);
    const last = repo.movies.request(owner.id,{...movie,tmdbId:408,title:"Last Film",originalTitle:"Last Film"},policy);
    await publish(last.targetId,1080);
    const jobs = () => db.query("SELECT * FROM operations ORDER BY id").all();
    const before = jobs();
    const fail = () => deliverNextNotification(repo.notifications.delivery,{
      fetcher:async () => new Response(null,{status:403}),smtp:async () => { throw {command:"RCPT TO",responseCode:550}; },
    });
    for (let i=0; i<2; i++) expect((await fail())?.state).toBe("failed");
    expect(await fail()).toBeNull();
    expect(jobs()).toEqual(before);
    expect(repo.movies.target(last.targetId)?.active_version_id).not.toBeNull();
  } finally { await f.close(); }
});
