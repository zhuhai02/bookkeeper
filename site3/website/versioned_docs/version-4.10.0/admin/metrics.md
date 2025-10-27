---
id: metrics
title: Metric collection
---

BookKeeper enables metrics collection through a variety of [stats providers](#stats-providers).

## Stats providers

BookKeeper has stats provider implementations for four five sinks:

Provider | Provider class name
:--------|:-------------------
[Codahale Metrics](https://mvnrepository.com/artifact/com.tongtech.bookkeeper.stats/codahale-metrics-provider) | `com.tongtech.bookkeeper.stats.CodahaleMetricsProvider`
[Prometheus](https://prometheus.io/) | `com.tongtech.bookkeeper.stats.prometheus.PrometheusMetricsProvider`
[Finagle](https://twitter.github.io/finagle/guide/Metrics.html) | `com.tongtech.bookkeeper.stats.FinagleStatsProvider`
[Ostrich](https://github.com/twitter/ostrich) | `com.tongtech.bookkeeper.stats.OstrichProvider`
[Twitter Science Provider](https://mvnrepository.com/artifact/com.tongtech.bookkeeper.stats/twitter-science-provider) | `com.tongtech.bookkeeper.stats.TwitterStatsProvider`

> The [Codahale Metrics]({{ site.github_master }}/bookkeeper-stats-providers/codahale-metrics-provider) stats provider is the default provider.

## Enabling stats providers in bookies

Two stats-related [configuration parameters](../reference/config/) are available for bookies:

Parameter | Description | Default
:---------|:------------|:-------
`enableStatistics` | Whether statistics are enabled for the bookie | `false`
`statsProviderClass` | The stats provider class used by the bookie | `com.tongtech.bookkeeper.stats.CodahaleMetricsProvider`


To enable stats:

* set the `enableStatistics` parameter to `true`
* set `statsProviderClass` to the desired provider (see the [table above](#stats-providers) for a listing of classes)

<!-- ## Enabling stats in the bookkeeper library

TODO
-->
