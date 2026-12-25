---
"bielu-wolverine": minor
---

Move `Bielu.Wolverine.Kafka.Confluent` from Wolverine 7.0.0-rc.5 to stable Wolverine 7.4.3, and run its listener on Wolverine's shared receive loop. The listener now reports its loop's health and backs off when Kafka refuses its permissions. Fixes a stop during a poll error that threw and left the consumer open, a consumer that could close while a handler was still running, offsets never committed again after a failed commit or a stop during a handler, records skipped when the receiver failed partway through a polled batch, and a topic routing rule added twice when resource setup runs before the host starts. The package has its own nuget.org page.
