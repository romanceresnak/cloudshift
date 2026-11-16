# Images for "I Changed My DynamoDB Keys While the Shop Kept Taking Orders"

| # | File | Where in the article | Caption | Alt text |
|---|---|---|---|---|
| 0 | `00-cloudshift-cover.png` (ready) | Cover / hero image, above the title | – | Cover: "I Changed My DynamoDB Keys While the Shop Kept Taking Orders". One API in front of two tables, Blue keyed by orderId and Green keyed by customer and order, with copy and sync between them. |
| 1 | `01-cloudshift-architecture.png` (ready) | "The architecture", right under the heading | CloudShift on AWS: a stable front door, two environments, and a workflow that decides which one is in charge. | Architecture diagram: customer, API Gateway, API Lambda and an SQS FIFO queue feed a writer Lambda. The writer writes to the Blue table before the cutover and to the Green table after it. A stream from Blue and a copy function fill Green. Step Functions changes a control record with an epoch, which the writer checks on every write. |
| 2 | `02-three-numbers.png` (ready) | "The three numbers that make it safe", after the first paragraph | Three numbers, three races: version on every order, epoch on the control record, operation id on every request. | Three cards. Version: a late copy can't overwrite a newer change. Epoch: a write already running can't commit after writes are held. OperationId: a second delivery of the same message does nothing. |
| 3 | `03-cutover-timeline.png` (ready) | "The switch, step by step", right under the heading | The cutover: writes are held for a few seconds, the API keeps accepting, and the queue empties into Green. | Timeline with four phases: syncing, validating, hold and cutover. The API answers 202 the whole time. Writes go to Blue, are held, then go to Green. The epoch moves from 1 to 2 to 3. The queue grows during the hold and empties after the cutover. |
| 4 | `04-broken-transform-refused.png` (**screenshot from your AWS run**) | "When the migration should be refused", after the second paragraph | The candidate check finds orders whose cents were dropped. The workflow refuses the migration and users stay on Blue. | CloudShift dashboard after a migration with a broken transformation: phase ABORTED, Blue still active, and the candidate validation listing an order whose total is 1509 cents in Blue and 1500 cents in Green. |
| 5 | `05-client-view.png` (**screenshot from your AWS run**) | "Results", right under the heading | Same URL throughout: what the client saw during the migration. The red band is the write hold. | CloudShift dashboard after a successful migration: Green active, epoch 3, the chart of accept latency and queue depth with a short red band where writes were held, and the client check showing 0 missing and 0 duplicated orders. |

## How to capture 4 and 5

- **5:** Dashboard → Seed 500 → Start order traffic → Migrate architecture → wait for COMPLETED → Verify my orders → screenshot the whole page. Add a red box around the chart's red band and the "0 missing, 0 duplicated" line.
- **4:** Reset demo → Seed 500 → Migrate with a broken transform → screenshot. Add a red box around the "Validation of the candidate" panel, on the sample showing different `totalCents`.
- Optionally a third screenshot: the Step Functions execution graph in the console (green path through Cutover, or red path into Abort). A good image for the "Workflow Studio" tip in the challenge.

Diagram sources (`.drawio`) and the generator script are in `docs/diagrams/`.
