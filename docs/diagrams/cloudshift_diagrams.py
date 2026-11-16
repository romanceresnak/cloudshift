"""Diagrams for 'I Changed My DynamoDB Keys While the Shop Kept Taking Orders'."""
import os
import sys

os.environ.setdefault("AWS_ICON_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                                   "node_modules", "aws-icons", "icons"))
from brand import *  # noqa

OUT = sys.argv[1] if len(sys.argv) > 1 else "out"
os.makedirs(OUT, exist_ok=True)
I_USER = "resource/User"
I_APIGW = "architecture-service/AmazonAPIGateway"
I_LAMBDA = "architecture-service/AWSLambda"
I_SQS = "architecture-service/AmazonSimpleQueueService"
I_DDB = "architecture-service/AmazonDynamoDB"
I_TABLE = "resource/AmazonDynamoDBTable"
I_STREAM = "resource/AmazonDynamoDBStream"
I_SFN = "architecture-service/AWSStepFunctions"
I_S3 = "architecture-service/AmazonSimpleStorageService"
I_CW = "architecture-service/AmazonCloudWatch"
I_CLOUD = "architecture-group/AWSCloud"
NOTE = "Code: github.com/romanceresnak/cloudshift"


class Big(Diagram):
    """Same brand, ~40% larger text so it stays readable at article width."""
    S = 1.4

    def text(self, value, x, y, w, h, size=15, **kw):
        g = int(round(size * self.S)) - size
        return super().text(value, x, y - g / 2, w, h + g, size=int(round(size * self.S)), **kw)

    def card(self, x, y, w, h, title=None, body="", size=14, title_size=16, **kw):
        return super().card(x, y, w, h, title, body, size=int(round(size * self.S)),
                            title_size=int(round(title_size * self.S)), **kw)

    def pill(self, text, x, y, kind="ok", w=None, size=12):
        return super().pill(text, x, y - 5, kind, w=int((w or (len(text) * 8 + 28)) * 1.3), size=int(round(size * self.S)))

    def header(self, eyebrow, title, subtitle=None):
        self.text(eyebrow.upper(), 60, 30, 1400, 22, size=14, color=ORANGE, bold=True)
        Diagram.text(self, title, 60, 62, self.W - 120, 56, size=42, color=INK, bold=True)
        if subtitle:
            self.text(subtitle, 60, 124, self.W - 120, 28, size=16, color=SUB)
        self.v("", f"rounded=0;html=1;fillColor={ORANGE};strokeColor=none;", 60, 168, 72, 5)

    def footer(self, note=""):
        y = self.H - 50
        self.v("", f"rounded=0;html=1;fillColor={LINE};strokeColor=none;", 60, y, self.W - 120, 1)
        Diagram.text(self, f"<b>{AUTHOR}</b> · {ROLE} · {SITE}", 60, y + 12, 800, 24, size=15, color=SUB)
        Diagram.text(self, note, self.W - 760, y + 12, 700, 24, size=15, color=MUTED, align="right")


def ico(d, name, x, y, label, sub=None, size=60, lw=190):
    cid = Diagram.icon(d, name, x, y, size)
    lbl = f"<b>{label}</b>" + (f"<br><font color='{MUTED}'>{sub}</font>" if sub else "")
    Diagram.text(d, lbl, x + size / 2 - lw / 2, y + size + 6, lw, 44, size=17, color=INK, align="center", valign="top")
    return cid


# ------------------------------------------------------------------ 00 cover
def cover():
    d = Diagram(1600, 840, "cover")
    d.v("", f"rounded=0;html=1;fillColor={SOFT};strokeColor=none;", 0, 0, 1600, 840)
    d.v("", f"rounded=0;html=1;fillColor={ORANGE};strokeColor=none;", 0, 0, 1600, 8)
    d.text("AWS SERVERLESS · AMAZON DYNAMODB · STEP FUNCTIONS", 90, 130, 900, 24, size=18, color=ORANGE, bold=True)
    d.text("I Changed My DynamoDB Keys While the Shop Kept Taking Orders", 90, 170, 840, 200,
           size=50, color=INK, bold=True, valign="top")
    d.text("A blue/green migration to a new data model, with the data proven equal before anyone moves.",
           90, 320, 820, 70, size=26, color=SUB, valign="top")
    d.pill("Same URL throughout", 90, 420, "info", w=230, size=14)
    d.pill("Writes held, never rejected", 336, 420, "ok", w=290, size=14)
    d.pill("Bad data → refused", 642, 420, "bad", w=220, size=14)

    d.v("", "rounded=1;arcSize=6;absoluteArcSize=1;html=1;fillColor=#FFFFFF;strokeColor=#E9EBED;strokeWidth=1.5;",
        990, 130, 520, 560)
    api = d.card(1140, 170, 220, 64, None, "<b>Same API</b>", align="center", size=18, accent=ORANGE)
    blue = d.card(1015, 400, 180, 110, None, f"<b><font color='{BLUE}'>Blue</font></b><br>"
                  f"<font color='{MUTED}'>PK orderId</font>", align="center", size=19, stroke=BLUE)
    green = d.card(1305, 400, 180, 110, None, f"<b><font color='{GREEN}'>Green</font></b><br>"
                   f"<font color='{MUTED}'>PK CUSTOMER#<br>SK ORDER#</font>", align="center", size=19, stroke=GREEN)
    d.edge(api, blue, color=GREY_OUT, width=2, dashed=True, exit=(0.3, 1), entry=(0.5, 0))
    d.edge(api, green, color=GREEN, width=3, exit=(0.7, 1), entry=(0.5, 0))
    d.edge(blue, green, "copy + sync", color=SUB, width=2)
    d.text("<b>epoch 1 → 2 → 3</b><br><font color='#879196'>the fence every write checks</font>",
           1040, 570, 420, 70, size=18, color=INK, align="center")
    d.text(f"<b>{AUTHOR}</b> · {ROLE} · {SITE}", 90, 750, 900, 30, size=17, color=SUB)
    return d


# ------------------------------------------------------------------ 01 architecture
def architecture():
    d = Big(1600, 1000, "architecture")
    d.header("CloudShift · architecture",
             "One front door, two environments, one record that decides",
             "Writes are queued and applied to whichever environment the control record names. Step Functions moves that record.")
    T = lambda *a, **k: Diagram.text(d, *a, **k)  # noqa: E731

    d.group(40, 200, 650, 330, "Front door · never changes", color=MUTED)
    user = ico(d, I_USER, 80, 270, "Customer")
    apigw = ico(d, I_APIGW, 240, 270, "API Gateway", "HTTP API")
    api = ico(d, I_LAMBDA, 400, 270, "API", "Lambda")
    sqs = ico(d, I_SQS, 560, 270, "SQS FIFO", "group = orderId")
    d.edge(user, apigw, color=SUB, width=2.5)
    d.edge(apigw, api, color=SUB, width=2.5)
    d.edge(api, sqs, "write", color=SUB, width=2.5)
    T("POST → operation ACCEPTED → queued → <b>202</b>", 70, 420, 600, 30, size=18, color=SUB)
    T("GET → read from the active table", 70, 455, 600, 30, size=18, color=SUB)

    writer = ico(d, I_LAMBDA, 560, 600, "Writer", "Lambda")
    d.edge(sqs, writer, color=SUB, width=2.5, exit=(1, 0.5), entry=(0.5, 0), points=[(665, 300), (665, 565), (590, 565)])

    d.group(760, 200, 330, 330, "Blue · orders-v1", color=BLUE, fill=BLUE_BG)
    bt = ico(d, I_TABLE, 800, 280, "orders-v1", "PK orderId")
    bs = ico(d, I_STREAM, 960, 280, "Stream", "every change")
    T("list orders = Scan", 790, 440, 280, 30, size=18, color=BLUE)

    d.group(1230, 200, 330, 330, "Green · orders-v2", color=GREEN, fill=GREEN_BG)
    gt = ico(d, I_TABLE, 1365, 280, "orders-v2", "PK CUSTOMER# · SK ORDER#", lw=280)
    T("list orders = Query", 1260, 440, 280, 30, size=18, color=GREEN)

    point = lambda x, y: d.v("", "point;html=1;fillColor=none;strokeColor=none;", x, y, 1, 1)  # noqa: E731
    sync = ico(d, I_LAMBDA, 1130, 230, "Sync", None, size=56, lw=100)
    copy = ico(d, I_LAMBDA, 1130, 380, "Copy", None, size=56, lw=100)
    d.edge(bs, sync, color=GREEN, width=2.5, exit=(1, 0.3), entry=(0, 0.5))
    d.edge(sync, gt, color=GREEN, width=2.5, exit=(1, 0.5), entry=(0, 0.3))
    d.edge(point(1090, 408), copy, color=GREEN, width=2.5)
    d.edge(copy, gt, color=GREEN, width=2.5, exit=(1, 0.5), entry=(0, 0.8))
    T("newer version wins", 1098, 325, 130, 30, size=14, color=GREEN, align="center")

    d.edge(writer, point(925, 530), "before cutover", color=BLUE, width=3, exit=(1, 0.3), points=[(925, 618)])
    d.edge(writer, point(1395, 530), "after cutover", color=GREEN, width=3, dashed=True, exit=(1, 0.7),
           points=[(1395, 642)])

    d.group(40, 720, 1520, 200, "Control plane", color=NAVY)
    sfn = ico(d, I_SFN, 90, 775, "Step Functions", "migration workflow")
    ctl = Diagram.card(d, 300, 770, 420, 100, None,
                       "<b>control record</b><br><font color='#545B64'>active = blue · <b>epoch</b> = 1 · writes = OPEN</font>",
                       size=20, accent=ORANGE, align="center")
    ops = Diagram.card(d, 760, 770, 330, 100, None,
                       "<b>operations</b><br><font color='#545B64'>ACCEPTED → DONE</font>",
                       size=20, accent=NAVY, align="center")
    s3 = ico(d, I_S3, 1170, 775, "S3", "reports")
    cw = ico(d, I_CW, 1370, 775, "CloudWatch", "logs · 2 alarms")
    d.edge(sfn, ctl, "hold / cutover", color=ORANGE, width=3)
    d.edge(writer, ctl, "fence check", color=ORANGE, width=2.5, dashed=True, exit=(0, 0.5), entry=(0.5, 0),
           points=[(510, 630)])
    d.footer(NOTE)
    return d


# ------------------------------------------------------------------ 02 three numbers
def three_numbers():
    d = Big(1600, 940, "three-numbers")
    d.header("CloudShift · what makes the switch safe",
             "Three numbers, three races",
             "Each number lives somewhere different and stops a different way of losing or duplicating an order.")
    cols = [
        ("version", "on every order", BLUE,
         "<b>Race:</b> the copy and the stream sync deliver the same order to Green, in any order.",
         "Green accepts a write only if it is <b>newer</b>. A late copy of v6 can't overwrite v7. A delete becomes a tombstone, one version higher.",
         "attribute_not_exists(PK)<br>OR version &lt; :v"),
        ("epoch", "on the control record", ORANGE,
         "<b>Race:</b> a write that is already running when writes are held.",
         "Every write is a transaction that checks the epoch it read. Holding writes bumps the epoch, so the running write <b>can't commit</b>.",
         "ConditionCheck:<br>epoch = :e AND writes = OPEN"),
        ("operationId", "on every request", GREEN,
         "<b>Race:</b> SQS delivers the same message twice, before or after the switch.",
         "The operation moves ACCEPTED → DONE in the same transaction as the order. A second delivery <b>does nothing</b>. It lives outside Blue and Green.",
         "status = ACCEPTED<br>→ DONE"),
    ]
    for i, (name, where, colr, race, fix, code) in enumerate(cols):
        x = 60 + i * 500
        d.v("", f"rounded=1;arcSize=6;absoluteArcSize=1;html=1;fillColor=#FFFFFF;strokeColor={LINE};strokeWidth=1.5;",
            x, 210, 470, 600)
        d.v("", f"rounded=0;html=1;fillColor={colr};strokeColor=none;", x, 210, 470, 8)
        Diagram.text(d, f"<b>{name}</b>", x + 30, 245, 420, 50, size=40, color=colr)
        Diagram.text(d, where, x + 30, 300, 420, 30, size=20, color=MUTED)
        Diagram.text(d, race, x + 30, 350, 410, 110, size=20, color=INK, valign="top")
        Diagram.text(d, fix, x + 30, 450, 410, 190, size=20, color=SUB, valign="top")
        d.v(code, f"rounded=1;arcSize=6;absoluteArcSize=1;whiteSpace=wrap;html=1;fontFamily=Courier New;fillColor={SOFT};"
                  f"strokeColor=none;fontSize=18;fontColor={INK};align=left;spacingLeft=16;", x + 30, 660, 410, 110)
    d.footer(NOTE)
    return d


# ------------------------------------------------------------------ 03 cutover timeline
def cutover():
    d = Big(1600, 940, "cutover")
    d.header("CloudShift · the switch",
             "Writes are held for seconds. Requests are never refused.",
             "Illustration of one migration. Measured durations are in the article.")
    x0, x1 = 300, 1540
    phases = [("SYNCING", "copy + stream sync", 0.0, 0.40, BLUE_BG, BLUE),
              ("VALIDATING", "candidate check", 0.40, 0.58, BLUE_BG, BLUE),
              ("HOLD", "final check", 0.58, 0.70, RED_BG, RED),
              ("CUTOVER", "queue drains into Green", 0.70, 1.0, GREEN_BG, GREEN)]
    X = lambda f: x0 + f * (x1 - x0)  # noqa: E731
    for name, sub, a, b, bg, fg in phases:
        d.v(f"<b>{name}</b><br><font style='font-size:16px' color='{SUB}'>{sub}</font>",
            f"rounded=0;whiteSpace=wrap;html=1;fontFamily=Helvetica;fillColor={bg};strokeColor=#FFFFFF;strokeWidth=3;"
            f"fontSize=20;fontColor={fg};", X(a), 200, X(b) - X(a), 80)
    for f, colr in [(0.58, RED), (0.70, GREEN)]:          # markers first, so the bars sit on top
        d.v("", f"rounded=0;html=1;fillColor={colr};strokeColor=none;", X(f) - 1, 300, 3, 420)
    rows = [("API answers", 320), ("Writes land in", 420), ("Epoch", 520), ("Waiting in queue", 620)]
    for label, y in rows:
        Diagram.text(d, f"<b>{label}</b>", 60, y, 220, 60, size=21, color=INK)
        d.v("", f"rounded=0;html=1;fillColor=#E9EBED;strokeColor=none;", 60, y + 78, 1480, 1)
    bar = lambda a, b, y, txt, bg, fg: d.v(  # noqa: E731
        txt, f"rounded=1;arcSize=20;whiteSpace=wrap;html=1;fontFamily=Helvetica;fillColor={bg};strokeColor={fg};"
             f"fontColor={fg};fontStyle=1;fontSize=19;", X(a) + 4, y + 8, X(b) - X(a) - 8, 46)
    bar(0, 1.0, 320, "202 Accepted, the whole time", GREEN_BG, GREEN)
    bar(0, 0.58, 420, "Blue", BLUE_BG, BLUE)
    bar(0.58, 0.70, 420, "held", RED_BG, RED)
    bar(0.70, 1.0, 420, "Green", GREEN_BG, GREEN)
    bar(0, 0.58, 520, "1", "#FFFFFF", SUB)
    bar(0.58, 0.70, 520, "2", "#FFFFFF", RED)
    bar(0.70, 1.0, 520, "3", "#FFFFFF", SUB)
    # queue: flat, rises while writes are held, falls after the cutover
    pts = [(0, 0.05), (0.58, 0.05), (0.70, 0.95), (0.80, 0.08), (1.0, 0.05)]
    base, hgt = 690, 70
    xy = [(X(a), base - ya * hgt) for a, ya in pts]
    cid = f"c{d.n}"; d.n += 1
    inner = "".join(f'<mxPoint x="{x}" y="{y}"/>' for x, y in xy[1:-1])
    d.cells.append(
        f'<mxCell id="{cid}" value="" style="edgeStyle=none;html=1;endArrow=none;strokeColor={AMBER};strokeWidth=4;" edge="1" parent="1">'
        f'<mxGeometry relative="1" as="geometry"><mxPoint x="{xy[0][0]}" y="{xy[0][1]}" as="sourcePoint"/>'
        f'<mxPoint x="{xy[-1][0]}" y="{xy[-1][1]}" as="targetPoint"/><Array as="points">{inner}</Array></mxGeometry></mxCell>')
    Diagram.text(d, f"<b><font color='{RED}'>▲ hold</font></b>: writes = HELD, epoch + 1. A write still running fails its fence check and goes back to the queue.",
                 60, 740, 1480, 34, size=19, color=SUB)
    Diagram.text(d, f"<b><font color='{GREEN}'>▲ cutover</font></b>: active = green, writes = OPEN, epoch + 1. The waiting operations are applied to Green.",
                 60, 780, 1480, 34, size=19, color=SUB)
    d.footer("Illustration. Measured values in the article.")
    return d


if __name__ == "__main__":
    for name, fn in [("00-cloudshift-cover", cover), ("01-cloudshift-architecture", architecture),
                     ("02-three-numbers", three_numbers), ("03-cutover-timeline", cutover)]:
        print(fn().save(os.path.join(OUT, name + ".drawio")))
