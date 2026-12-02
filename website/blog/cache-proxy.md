---
slug: cache-proxy
title: The BuildBuddy Cache Proxy
description: How BuildBuddy edge caches save customers time and money by moving data closer to where it's used.
authors: iain
date: 2026-12-02:12:00:00
image: /img/cache-proxy.png
tags: [engineering, bazel, cache, cloud]
---

Cloud providers have made it easier than ever to deploy, manage, and scale software that runs on machines all over the world. One downside is that these providers charge for data leaving their cloud, or "egress." Typically that's a few cents per gigabyte sent to the internet, plus another cent for going through a load balancer, plus a fraction of a cent for the processing done on the load balancer, oh and there's another cent or two for replicating data across availability zones, and those availability zones aren't _always_ "available" so you really do need replication. This all adds up, and it incentivizes customers to keep their data storage and processing in one provider's cloud. So, what do you do when you run a giant cache storing build and test artifacts and you want to serve customers using every cloud provider all over the world? You cache it.

<!-- truncate -->

## Motivation

Way back in the year 1 BCP (Before Cache Proxy), BuildBuddy cloud was implemented by two kinds of servers: the cache servers and the remote executors. The cache servers ran as a persistent StatefulSet handling Bazel's remote cache API as well as authentication/authorization, usage tracking, cache hit tracking, and other system bookkeeping. The remote executors ran as autoscaling deployments executing build and test actions via Bazel's remote execution API.

As we grew, we started to run executors in different regions and on different cloud providers. This allowed us to run executors on spot instances wherever capacity permitted, but it also increased the latency and cost of cache reads and writes.

![](/img/blog/cache-proxy-pre-cache-proxy.webp)
_The Pre-Cache-Proxy architecture: cache servers run across zones in a region and executors run across regions. Most cache traffic crosses zonal/regional boundaries._

## BuildBuddy Cache Proxy

To address the increasing latency and costs, we added a read-through/write-through cache layer co-located with each executor deployment: the cache proxy. The cache proxy implements Bazel's remote caching APIs: `ActionCache`, `ByteStream`, and `ContentAddressableStorage`. Proxies cache content-addressable contents on read/write locally and proxy all action cache traffic, writes, and CAS read misses through to the cache servers.

![](/img/blog/cache-proxy-post-cache-proxy.webp)
_The Post-Cache-Proxy architecture: all executor cache traffic flows through a co-located cache proxy, making reads fast and cheap._

Most of the challenges in building the cache proxy arose from the assumption that all cache traffic was served by the cache servers. Authentication, authorization, usage tracking, cache hit tracking, and eviction all relied on this. Because reads served from proxies never reach the cache servers, we had to come up with new ways to ensure these features continued to work.

### Authentication and Authorization

Our authentication and authorization logic runs in the BuildBuddy cache servers and relies on a central database. Rather than replicate this database, we built authentication and authorization APIs that the proxies use to validate client requests. Because we use JWTs for authentication and we didn't want to expose the JWT signing key in all environments where we run proxies, we added support for asymmetrically-signed JWTs. Using these asymmetrically-signed JWTs, proxies can authenticate incoming requests with the cache servers, receive a JWT in response, and use that for any additional authorization done internally in the proxy.

### Cache Consistency

To avoid cache inconsistency bugs between cache proxies and cache servers, we:

1. Always serve `FindMissingBlobs` out of the cache servers
2. Asynchronously refresh artifact access times in the cache servers for requests served out of the proxy's cache

The `FindMissingBlobs` forwarding matters because those existence checks usually precede a request that relies on that artifact being present, like a remote execution in a different cluster. The access time refresher exists to prevent artifacts that are frequently accessed in cache proxies from being evicted from the cache servers. If a cache artifact is read frequently from the proxy, those reads don't reach the cache servers, leading them to believe the artifact isn't in use. The asynchronous access time updates are buffered in memory and flushed to the cache servers regularly.

### Action Cache Consistency

If you really know your stuff, you may have noticed a problematic corner case above. Most Bazel cache artifacts are stored in content-addressable storage where the key is a hash of the value. If the value changes, the key does too, so the only consistency question is presence. Action cache entries are mutable, so in addition to worrying about presence, we have to worry about their value.

At first, we always served action cache requests out of the cache servers. That worked, but it meant sending the same unchanged results between clusters over and over. So we optimized the cache proxy to store action results locally and serve them only when they match what's stored in the cache servers. The proxy sends the hash of its cached `ActionResult` in the `GetActionResult` RPC, and the cache servers omit the value from the response if it matches.

### Hit-Tracking

BuildBuddy's cache scorecard and usage tracking count cache requests per invocation. That tracking happens in the cache servers. Reads served from a proxy's cache never reach the cache servers, so we built a mechanism for proxies to report cache hits asynchronously.

### Encryption

Cache proxies support [customer-managed encryption keys](/blog/customer-managed-encryption-keys) by encrypting cache contents at rest using the cache encryption key fetched from the cache servers. Local cache encryption in the cache proxy can be disabled (and all cache contents stored unencrypted) by setting `--crypter.allow_local_cache_encryption=false`. This should only be used for on-prem cache proxies running in a trusted environment.

## On-Premises

Customers can run cache proxies on-premises, next to their CI runners or self-hosted executors, or to handle Bazel traffic directly. There's a [Helm chart](https://github.com/buildbuddy-io/buildbuddy-helm/tree/master/charts/buildbuddy-enterprise-cache-proxy) and a [setup guide](/docs/enterprise-proxy) with sizing advice. Once it's running, point Bazel's `--remote_cache` at the proxy in place of BuildBuddy.

Organization administrators can view details about running cache proxies, including cache performance, directly in the [BuildBuddy UI](https://app.buildbuddy.io/cache-proxies/).

![](/img/blog/cache-proxy-page.webp)
_The cache proxies page in the BuildBuddy UI._

## Conclusion

We've been running cache proxies in production for almost a year. Cache reads that used to cross zonal, regional, or cloud boundaries now only cross them on misses, and executor scale-up events have become less disruptive as warm cache proxies are always nearby.

Putting a cache in front of our cache was the easy part. Most of the work went into features that relied on cache servers handling every request, and making each of them work when they don't.

If your builds or executors run far from our cache servers, a cache proxy will probably save you time and money. The [setup guide](/docs/enterprise-proxy) is the place to start, and if you have questions you can find us on [Slack](https://community.buildbuddy.io/) or at [hello@buildbuddy.io](mailto:hello@buildbuddy.io).
