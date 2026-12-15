# Podible

I've spent the past 12 years downloading and serving media from torrents. My setup has evolved a lot. 

I used to literally go to multiple torrent websites and type in "my show s03e03" right after it had aired that day. I watched everything on VLC on my laptop. Then I got an external hard drive.

I started curating my catalog. I handcrafted the file and folder hierarchy. I took an opinionated stance on what the file name format should be — for aesthetic reasons.

This was quite tedious though. I found FileBot to help me rename the files how I wanted. 

FileBot served me very well. It's one of my favorite pieces of software. It was ahead of its time. The first few times I used it were amazing. It looked up TV episode titles from TheTVDB so I didn't have to, and renamed an entire season pack instantly.

When you use private torrent trackers, a recurring operational headache is that you need to seed stuff. You can't just download it and rename it, you need to download it and copy it or rename the files in your torrent client one by one. 

FileBot could output symlinks, which solved this problem: I would keep all data in its original torrent format, and use FileBot to create symlinks in a location Plex would read. 

Sonarr brought this even further. Previously I was using FlexGet to monitor tracker RSS feeds and automatically download torrents into my client, which i would then run Filebot on automatically when they finished, but Sonarr automated things at a much higher level by introducing the concept of shows being "monitored", and supervising downloads all the way through my torrent client. Adding a new show would simultaneously search for episodes to fill its back catalog, AND automatically download episodes of any future shows as soon as they aired. 

My primary goal has always been to automate even more of the workflow. 

At this point, nearly everything is automated. Sonarr & Radarr are excellent at managing my movie and TV catalogs. But as my operation has scaled, the day-to-day maintenance has simply turned into less-frequent but more complicated events. 

There are still some manual parts. Sometimes my RAID array gets full and I need to go delete a bunch of stuff or else the entire system grinds to a halt. 

Sometimes I upgrade my RAID array, and I face the variable swap problem: I can't connect both arrays to my computer at the same time, so I have to delete and redownload the entire catalog.

Sometimes I open up my torrent client and I see hundreds of unregistered torrents that I need to go clean up.

Sometimes I open up my torrent client and I see hundreds of timed out torrents that I need to go clean up.

Sometimes I open up my torrent client and I see dozens of torrents that are half-complete and have just been stuck for months. 

I go into Sonarr and it tells me that there's something that failed to import. I have no idea what it is and how to fix it.

The fully-automated stack is a dozen microservices all with small incompatibilites with each other. It's hard to track the time from when a request is made to "I got an email that the movie is on Plex". We lose time in polling loops — from the torrent client to Sonarr, then from Sonarr to Seerr. These are solvable, but with more configuration. 

Solutions to all of these things have been built, but they are fragmented. Podible brings them all together. 

Podible is a replacement for Sonarr, Radarr, Seerr, Readarr, LazyLibrarian, qBittorrent, cross-seed, qbit_manage, and qui.

Fully active management of torrents. If you change a storage path, it should not require any sort of one-time manual intervention to move the torrents to the new location. The app just does it.

Maximizing cross-seeds at all times. Podible maintains a healthy, actively seeding collection. If a release gets trumped across enough trackers, Podible will opt to download the replacement to maximize seed size and maintain collection health and live-ness. Podible does not keep torrents just to seed, and _prefers_ not to keep data that isn't seeding anywhere, unless it's the last copy.

Automatic catalog rotation. When the catalog reaches a maximum size, Podible will automatically prune the least-watched, easy to reacquire shows and movies to leave room for new requests.

The torrent client is an implementation detail. What if I told you, so many of your problems come from looking at the torrent client's UI? We shouldn't have to. Podible just handles it. You don't have to set up special categories or labels.

Resource efficient. [screenshot of resource consumption from grafana of the sum of sonarr + radarr + rTorrent + bazarr + seerr + whatever the fuck else, compared to podible]

It does books and audiobooks too. (It actually started as Sonarr for books!)

Rebuild without rebuilding your configuration. if you lose your array, Podible remembers what belongs in your library and restores it.

Automatic recovery, not just automatic downloading. A stalled download, failed import, or vanished file shouldn’t become homework. Podible diagnoses it, retries where appropriate, and finds another release when necessary.

Requests are like Uber Eats. Users should be able to easily see exactly why the download is taking so long.

Quality upgrades without babysitting. Acquire something acceptable now, replace it when a better version appears, and keep the working copy until its replacement is verified.

Anime actually works. TV structure doesn't force everything into seasons. Related series, alternate episode numbering, specials, and different viewing orders are all first class concepts.

Smart season pack upgrades. Podible tries to maintain continuity on individual episode releases so that the season pack torrent you eventually upgrade to for long-term seeding doesn't have to redownload data. 

