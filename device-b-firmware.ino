#include <WiFi.h>
#include <WebServer.h>
#include <Preferences.h>
#include <SPI.h>
#include <ESPmDNS.h>
#include <HTTPClient.h>
#include <WiFiClientSecure.h>
#include <ArduinoJson.h>
#include <time.h>
#include <esp_heap_caps.h>
#include <GxEPD2_3C.h>
#include <Fonts/FreeMonoBold9pt7b.h>
#include <Fonts/FreeMono9pt7b.h>
#include <string.h>

#define BUILD_VERSION "WD_S3_PARTNER_PROMPT_RESET2MS_V3"

// ESP32-S3 salvaged from the Pocket Device: keep its existing physical wires.
// The display-control pins below match the Pocket Device firmware exactly.
#define CS 10
#define DC 9
#define RST 8
#define BUSY 7
#define EPD_MOSI 11   // display DIN; SPI controller data-out
#define EPD_SCK 12    // display CLK; SPI controller clock

// WD controls have moved to the RIGHT-hand DevKitC-1 header.
// Both pins are GPIO1/GPIO2 near the top on the opposite side from GPIO7-12.
// Rewire the existing switch: GPIO1 <-> button <-> GND (active LOW).
#define REFRESH_BUTTON 1

// No external panel power-switch GPIO was used by the PD sketch; its e-paper
// VCC was wired directly to 3V3. -1 DISABLES the WD's old GPIO21 power gate.
// NOTE: some 7.5-inch HAT revisions require a separate PWR/enable connection.
// This macro is only correct for directly-powered panel-driver wiring.
#define PWR_PIN (-1)

// Use GPIO2 on the RIGHT-hand header to drive the MOSFET GATE ONLY.
// Motor current flows through the external MOSFET, not through the ESP GPIO.
// Gate must have a physical pull-down (e.g. 47k-100k) to avoid startup buzzing.
#define HAPTIC_PIN 2

GxEPD2_3C<GxEPD2_750c_Z08, GxEPD2_750c_Z08::HEIGHT> display(
  GxEPD2_750c_Z08(CS, DC, RST, BUSY)
);

WebServer server(80);
Preferences prefs;
const char* fallbackApSSID = "TaskDevice";
const char* fallbackApPassword = "tasks123";
bool usingFallbackAP = false;
String activeAddress = "";
String activeNetworkName = "";
bool mdnsActive = false;

const char* relayBaseUrl = "https://device-b-relay.onrender.com";
const char* relayToken = "abc123xyz789";
const char* firmwareVersion = "clean_scheduler_v4_https_insecure_psram_diag_no_ota";

// HTTPS is used because Render forces HTTP -> HTTPS.
// This reliability branch deliberately uses WiFiClientSecure::setInsecure(),
// matching the earlier working firmware and avoiding CA-chain failures seen with Render.


struct SavedNetwork {
  const char* ssid;
  const char* password;
};
SavedNetwork preferredNetworks[] = {
  {"Tomspot", "Tom00001"},
  {"VM6269662", "FollyDaRabbit123"},
  {"guest-dog", "givemeinternet"},
};
const int preferredNetworkCount = sizeof(preferredNetworks) / sizeof(preferredNetworks[0]);

unsigned long lastMetaPoll = 0;
const unsigned long metaPollInterval = 30000UL;
unsigned long lastTimeSync = 0;
const unsigned long timeSyncInterval = 21600000UL;
bool refreshInProgress = false;
bool renderJobQueued = false;
unsigned long targetJobId = 0;
unsigned long lastAckedJobId = 0;
bool timeSynced = false;

enum DeviceState { STATE_IDLE, STATE_POLL_META, STATE_FETCH_JOB, STATE_RENDER_JOB, STATE_ACK_JOB, STATE_COOLDOWN };
DeviceState deviceState = STATE_IDLE;

enum OpType : uint8_t { OP_CLEAR = 0, OP_RECT = 1, OP_FILL_RECT = 2, OP_LINE = 3, OP_TEXT = 4, OP_BAR_OUTLINE = 5, OP_BAR_FILL = 6, OP_URGENT_BORDER = 7, OP_REISSUE_BARS = 8, OP_CROSS = 9, OP_PROGRESS_META = 10, OP_SCHEDULE_PROGRESS_META = 11, OP_DOTTED_RECT = 12, OP_URGENT_TAB = 13, OP_DOTTED_LINE = 14, OP_BITMAP_REMOTE = 15, OP_TEXT_BITMAP_REMOTE = 16 };
enum FontType : uint8_t { FONT_MONO = 0, FONT_BOLD = 1, FONT_SMALL = 2 };
enum ColorType : uint8_t { COLOR_BLACK = 0, COLOR_RED = 1, COLOR_WHITE = 2 };

struct RenderOp {
  uint8_t type;
  int16_t x;
  int16_t y;
  int16_t x2;
  int16_t y2;
  int16_t w;
  int16_t h;
  uint8_t color;
  uint8_t font;
  int16_t value;
  char text[96];
};

const int MAX_OPS = 420;
RenderOp renderOps[MAX_OPS];
int renderOpCount = 0;
String currentPageType = "main";

const int SCRIBBLE_MAX_W = 320;
const int SCRIBBLE_MAX_H = 480;
const int SCRIBBLE_MAX_BYTES = ((SCRIBBLE_MAX_W * SCRIBBLE_MAX_H) + 7) / 8;
uint8_t *scribbleBlack = nullptr;
uint8_t *scribbleRed = nullptr;
int scribbleW = 0;
int scribbleH = 0;
bool scribbleLoaded = false;

const int MAX_BITMAP_SLOTS = 40;
struct BitmapSlot {
  bool loaded;
  uint32_t id;
  int16_t w;
  int16_t h;
  uint8_t *black;
  uint8_t *red;
};
BitmapSlot bitmapSlots[MAX_BITMAP_SLOTS];
int bitmapSlotCount = 0;

void clearBitmapSlots() {
  for (int i = 0; i < bitmapSlotCount; i++) {
    if (bitmapSlots[i].black) { free(bitmapSlots[i].black); bitmapSlots[i].black = nullptr; }
    if (bitmapSlots[i].red) { free(bitmapSlots[i].red); bitmapSlots[i].red = nullptr; }
    bitmapSlots[i].loaded = false;
  }
  bitmapSlotCount = 0;
}

// Lightweight diagnostics: kept simple to avoid changing the proven HTTP path.
String lastFaultStage = "none";
String lastFaultDetail = "";
int lastHttpCode = 0;
String lastHttpUrl = "";
unsigned long lastHttpMillis = 0;
unsigned long lastSuccessfulMetaMillis = 0;
unsigned long lastSuccessfulJobMillis = 0;
unsigned long lastSuccessfulAckMillis = 0;
unsigned long lastRenderMillis = 0;
int opsDropped = 0;
unsigned long lastWifiRetry = 0;
const unsigned long wifiRetryInterval = 60000UL;

struct ProgressRegion {
  uint8_t kind; // 0 task epoch, 1 schedule minutes
  int16_t x, y, w, h;
  uint32_t a;
  uint32_t b;
};

const int MAX_PROGRESS_REGIONS = 16;
ProgressRegion progressRegions[MAX_PROGRESS_REGIONS];
int progressRegionCount = 0;
unsigned long lastTimedMainRefresh = 0;
const unsigned long timedMainRefreshInterval = 300000UL; // 5 min

// Display/network isolation. Device B favours slow-safe behaviour over responsiveness.
bool displayBusyPhase = false;
unsigned long displayQuietUntil = 0;
const unsigned long displaySettleMs = 10000UL;
const unsigned long displayPowerSettleMs = 250UL;
const unsigned long displayBusyTimeoutMs = 60000UL;


struct RelayMeta {
  unsigned long pageRevision;
  String pageType;
  unsigned long jobId;
  unsigned long refreshRequested;
  unsigned long forceOTA;
  String firmwareVersionFromRelay;
};
RelayMeta latestMeta;

struct WallEvent {
  char key[97];
  char type[10];
  unsigned long epoch;
  char title[97];
  char location[73];
  char dueText[40];
  bool popUp;
  bool fired;
  uint16_t pattern[16];
  uint8_t patternLen;
};

const int MAX_WALL_EVENTS = 20;
const int MAX_FIRED_KEYS = 48;
WallEvent wallEvents[MAX_WALL_EVENTS];
int wallEventCount = 0;
char firedWallEventKeys[MAX_FIRED_KEYS][97];
int firedWallEventKeyCount = 0;
unsigned long latestWdAlertRevision = 0;
unsigned long lastAckedWdAlertRevision = 0;
bool activeWallAlarm = false;
WallEvent activeWallAlarmEvent;
unsigned long lastWallEventCheck = 0;
const unsigned long wallEventCheckIntervalMs = 1000UL;

// Wall alarm timing/safety. Duration 0 means continuous until relay mute.
uint16_t wdAlarmDurationSeconds = 30;
unsigned long wdMuteRevision = 0;
unsigned long lastSeenWdMuteRevision = 0;
bool wdMuteRevisionInitialized = false;
unsigned long activeWallAlarmStartMillis = 0;
unsigned long activeWallAlarmStepMillis = 0;
uint8_t activeWallAlarmPatternIndex = 0;
const unsigned long wallAlarmGuardWindowSeconds = 30UL;
unsigned long lastAlarmMetaPoll = 0;
const unsigned long alarmMetaPollIntervalMs = 5000UL;

// Partner pages exist in relay Build 8Q; no relay/firmware protocol changes.
// GPIO1 short: refresh or return to main. GPIO1 long (1.5s): cycle enabled
// partner pages 1..3, then return to main. Partner prompt rise auto-opens the
// partner page and generates an intense, timed haptic pattern.
const unsigned long partnerPollMs = 45000UL;
const unsigned long buttonLongMs = 1500UL;
const unsigned long partnerBuzzMs = 15000UL;
const unsigned long partnerBuzzOnMs = 470UL;
const unsigned long partnerBuzzOffMs = 110UL;
bool partnerEnabled[4] = {false, false, false, false};
unsigned long lastPartnerPoll = 0;
unsigned long lastPartnerRevision = 0;
unsigned long displayedPartnerRevision = 0;
int lastPartnerPromptPending = 0;
int partnerPendingFromRelay = 0;
bool partnerMetaReady = false;
bool partnerCycleRequested = false;
bool partnerReturnRequested = false;
bool partnerRefreshRequested = false;
bool partnerPopupRequested = false;
bool partnerBuzzActive = false;
unsigned long partnerBuzzStartMs = 0;
int activePartnerPage = 0;        // 0=main; 1..3=partner pages
int requestedPartnerPage = 0;     // 0=main; 1..3=partner pages
bool pendingPartnerNotification = false;


bool tryConnectOneNetwork(const char* ssid, const char* password, unsigned long timeoutMs);
void stopMDNS();
void startFallbackAP();
void connectPreferredOrFallback();
void syncTimeNow();
bool httpGET(String url, String &out);
bool httpGETBinary(String url, uint8_t *buf, size_t maxLen, size_t &outLen);
bool httpPOSTempty(String url);
bool fetchRelayMetaNow(RelayMeta &meta);
bool fetchRenderJobNow(unsigned long jobId);
bool ackCurrentJob(unsigned long jobId);
void runStateMachine();
void handleButtonRefresh();
void updateBootStatusScreen(const String &line1, const String &line2 = "");
bool updateDisplayFromRenderOps();
void renderCurrentOpsPaged();
uint16_t mapColor(uint8_t colorCode);
float progressFraction(const ProgressRegion &r);
void drawDynamicProgressFillsOnce();
void drawDottedLine(int x1, int y1, int x2, int y2, uint16_t color, int dash = 4, int gap = 4);
void drawDottedRect(const RenderOp &ro);
void drawUrgentTab(const RenderOp &ro);
void reconnectPreferredIfNeeded(bool force = false);
void setFault(const String &stage, const String &detail);
void parseWallEvents(JsonArray arr);
void processWallEvents();
void fireWallEvent(WallEvent &ev);
void runHapticPattern(const WallEvent &ev);
void setHaptic(bool on);
bool drawWallAlarmScreen(const WallEvent &ev);
bool ackWallAlertRevision(unsigned long rev);
bool wallAlarmDueSoon();
void serviceActiveWallAlarm();
void endActiveWallAlarm(const char* reason);
bool tryBeginWallAlarm(WallEvent &ev);
bool isPopupAlert(const WallEvent &ev);
void servicePartnerPages();
void servicePartnerHaptic();
bool fetchPartnerMeta();
bool fetchPartnerRender(int partnerId, bool popup);
void requestNextPartnerPage();
void requestMainPage();
void handlePartnerNextWeb();
void handleMainWeb();

void setFault(const String &stage, const String &detail) {
  lastFaultStage = stage;
  lastFaultDetail = detail;
  Serial.print("FAULT "); Serial.print(stage); Serial.print(": "); Serial.println(detail);
}

bool safeForNetwork() {
  if (refreshInProgress) return false;
  if (displayBusyPhase) return false;
  if (millis() < displayQuietUntil) return false;
  if (usingFallbackAP) return false;
  if (WiFi.status() != WL_CONNECTED) return false;
  return true;
}

bool waitForDisplay() {
  unsigned long start = millis();

  while (digitalRead(BUSY) == HIGH) {
    delay(10);

    if (millis() - start > displayBusyTimeoutMs) {
      Serial.println("Busy Timeout!");
      setFault("display", "BUSY_TIMEOUT");
      displayQuietUntil = millis() + displaySettleMs;
      return false;
    }
  }

  return true;
}

void displayWake() {
  // The salvaged PD wiring does not have a controllable EPD supply switch.
  if (PWR_PIN >= 0) {
    pinMode(PWR_PIN, OUTPUT);
    digitalWrite(PWR_PIN, HIGH);
  }
  delay(displayPowerSettleMs);
}

void displaySleep() {
  display.hibernate();
  delay(500);
  if (PWR_PIN >= 0) digitalWrite(PWR_PIN, LOW);
  displayQuietUntil = millis() + displaySettleMs;
}


bool firedKeySeen(const char* key) {
  if (!key || !key[0]) return false;
  for (int i = 0; i < firedWallEventKeyCount; i++) {
    if (strcmp(firedWallEventKeys[i], key) == 0) return true;
  }
  return false;
}

void rememberFiredKey(const char* key) {
  if (!key || !key[0] || firedKeySeen(key)) return;
  int slot = firedWallEventKeyCount % MAX_FIRED_KEYS;
  strncpy(firedWallEventKeys[slot], key, 96);
  firedWallEventKeys[slot][96] = '\0';
  if (firedWallEventKeyCount < MAX_FIRED_KEYS) firedWallEventKeyCount++;
}

void parseWallEvents(JsonArray arr) {
  wallEventCount = 0;
  for (JsonObject obj : arr) {
    if (wallEventCount >= MAX_WALL_EVENTS) break;
    WallEvent &ev = wallEvents[wallEventCount++];
    memset(&ev, 0, sizeof(WallEvent));
    const char* key = obj["key"] | "";
    const char* type = obj["type"] | "";
    const char* title = obj["title"] | "";
    const char* loc = obj["location"] | "";
    const char* due = obj["due_text"] | "";
    strncpy(ev.key, key, 96); ev.key[96] = '\0';
    strncpy(ev.type, type, 9); ev.type[9] = '\0';
    strncpy(ev.title, title, 96); ev.title[96] = '\0';
    strncpy(ev.location, loc, 72); ev.location[72] = '\0';
    strncpy(ev.dueText, due, 39); ev.dueText[39] = '\0';
    ev.epoch = obj["epoch"] | 0;
    ev.popUp = obj["pop_up"] | false;
    ev.fired = firedKeySeen(ev.key);
    JsonArray pat = obj["pattern_ms"].as<JsonArray>();
    ev.patternLen = 0;
    if (!pat.isNull()) {
      for (JsonVariant v : pat) {
        if (ev.patternLen >= 16) break;
        int ms = v | 0;
        if (ms < 0) ms = 0;
        if (ms > 5000) ms = 5000;
        ev.pattern[ev.patternLen++] = (uint16_t)ms;
      }
    }
  }
  Serial.print("WD events loaded: "); Serial.println(wallEventCount);
}

void setHaptic(bool on) {
  digitalWrite(HAPTIC_PIN, on ? HIGH : LOW);
}

void runHapticPattern(const WallEvent &ev) {
  // Blocking pattern is retained for prompt/nag only. Popup alerts use the
  // non-blocking active-alarm service so the firmware can still check duration/mute.
  if (ev.patternLen == 0) return;
  partnerBuzzActive = false;
  for (uint8_t i = 0; i < ev.patternLen; i++) {
    setHaptic((i % 2) == 0);
    delay(ev.pattern[i]);
  }
  setHaptic(false);
}

void drawWrappedAlarmText(const String &txt, int x, int y, int maxChars, int lineStep, int maxLines, bool bold, int textSize) {
  display.setFont(bold ? &FreeMonoBold9pt7b : &FreeMono9pt7b);
  display.setTextColor(GxEPD_BLACK);
  display.setTextSize(textSize);
  String remaining = txt;
  int line = 0;
  while (remaining.length() > 0 && line < maxLines) {
    String part = remaining;
    if (part.length() > maxChars) {
      int cut = maxChars;
      for (int i = maxChars; i > 8; i--) {
        if (part.charAt(i) == ' ') { cut = i; break; }
      }
      part = remaining.substring(0, cut);
      remaining = remaining.substring(cut);
      remaining.trim();
    } else {
      remaining = "";
    }
    display.setCursor(x, y + line * lineStep);
    display.print(part);
    line++;
  }
}

bool drawWallAlarmScreen(const WallEvent &ev) {
  // Alarm screen may not interrupt an already-started e-paper refresh, but it is
  // allowed to bypass the ordinary post-refresh network quiet period.
  if (refreshInProgress || displayBusyPhase) return false;
  refreshInProgress = true;
  displayBusyPhase = true;
  displayWake();
  display.init(115200, true, 2, false); // EXACT working standalone 2 ms reset, Waveshare reset circuit
  delay(300);
  display.setFullWindow();
  display.firstPage();
  do {
    display.fillScreen(GxEPD_WHITE);
    display.fillRect(0, 0, 800, 82, GxEPD_BLACK);
    display.setTextColor(GxEPD_WHITE);
    display.setFont(&FreeMonoBold9pt7b);
    display.setTextSize(3);
    display.setCursor(24, 56);
    display.print("ALARM");
    display.setTextColor(GxEPD_BLACK);
    display.setTextSize(2);
    display.setCursor(34, 126);
    display.print(ev.dueText[0] ? ev.dueText : "DUE NOW");
    drawWrappedAlarmText(String(ev.title[0] ? ev.title : "Task"), 34, 190, 22, 52, 4, true, 3);
    if (ev.location[0]) drawWrappedAlarmText(String(ev.location), 34, 410, 46, 30, 2, false, 2);
    display.drawRect(8, 92, 784, 380, GxEPD_BLACK);
    display.drawRect(12, 96, 776, 372, GxEPD_BLACK);
  } while (display.nextPage());
  displaySleep();
  displayBusyPhase = false;
  refreshInProgress = false;
  return true;
}

bool isPopupAlert(const WallEvent &ev) {
  return ev.popUp || strcmp(ev.type, "alert") == 0;
}

bool wallAlarmDueSoon() {
  if (!timeSynced || activeWallAlarm) return false;
  time_t nowT; time(&nowT);
  unsigned long nowEpoch = (unsigned long)nowT;
  for (int i = 0; i < wallEventCount; i++) {
    WallEvent &ev = wallEvents[i];
    if (!ev.fired && ev.epoch > nowEpoch && isPopupAlert(ev) && ev.epoch <= nowEpoch + wallAlarmGuardWindowSeconds) {
      return true;
    }
  }
  return false;
}

bool tryBeginWallAlarm(WallEvent &ev) {
  if (ev.fired) return true;
  if (refreshInProgress || displayBusyPhase) {
    setFault("alarm", "pending_display_busy");
    return false;
  }
  if (!drawWallAlarmScreen(ev)) {
    setFault("alarm", "pending_screen_busy");
    return false;
  }
  ev.fired = true;
  rememberFiredKey(ev.key);
  partnerBuzzActive = false;     // Deadline alarm always takes priority.
  setHaptic(false);
  activeWallAlarmEvent = ev;
  // Strong wall-device pattern: ~80% duty, bounded by relay-configured duration.
  // Do NOT drive the motor directly from GPIO2; use its external MOSFET.
  activeWallAlarmEvent.patternLen = 2;
  activeWallAlarmEvent.pattern[0] = 490;
  activeWallAlarmEvent.pattern[1] = 115;
  activeWallAlarm = true;
  activeWallAlarmStartMillis = millis();
  activeWallAlarmStepMillis = 0;
  activeWallAlarmPatternIndex = 0;
  Serial.print("WD active alarm started: "); Serial.println(ev.key);
  return true;
}

void fireWallEvent(WallEvent &ev) {
  if (ev.fired) return;
  Serial.print("WD fire event: "); Serial.print(ev.type); Serial.print(" "); Serial.println(ev.key);
  if (isPopupAlert(ev)) {
    // Do not mark the event fired until the alarm page has actually been drawn.
    tryBeginWallAlarm(ev);
    return;
  }
  ev.fired = true;
  rememberFiredKey(ev.key);
  runHapticPattern(ev);
}

void endActiveWallAlarm(const char* reason) {
  if (!activeWallAlarm) return;
  setHaptic(false);
  activeWallAlarm = false;
  activeWallAlarmStartMillis = 0;
  activeWallAlarmStepMillis = 0;
  activeWallAlarmPatternIndex = 0;
  lastSeenWdMuteRevision = wdMuteRevision;
  Serial.print("WD alarm ended: "); Serial.println(reason ? reason : "done");
  requestMainPage();
  renderJobQueued = true;
  deviceState = STATE_POLL_META;
}

void serviceActiveWallAlarm() {
  if (!activeWallAlarm) return;

  if (wdMuteRevision > lastSeenWdMuteRevision) {
    endActiveWallAlarm("relay_mute");
    return;
  }

  if (wdAlarmDurationSeconds > 0 && activeWallAlarmStartMillis > 0 &&
      millis() - activeWallAlarmStartMillis >= (unsigned long)wdAlarmDurationSeconds * 1000UL) {
    endActiveWallAlarm("duration_elapsed");
    return;
  }

  const WallEvent &ev = activeWallAlarmEvent;
  if (ev.patternLen == 0) return;

  unsigned long nowMs = millis();
  if (activeWallAlarmStepMillis == 0) {
    activeWallAlarmPatternIndex = 0;
    activeWallAlarmStepMillis = nowMs;
    setHaptic(true);
    return;
  }

  uint16_t dur = ev.pattern[activeWallAlarmPatternIndex];
  if (nowMs - activeWallAlarmStepMillis >= dur) {
    activeWallAlarmPatternIndex++;
    if (activeWallAlarmPatternIndex >= ev.patternLen) activeWallAlarmPatternIndex = 0;
    activeWallAlarmStepMillis = nowMs;
    setHaptic((activeWallAlarmPatternIndex % 2) == 0);
  }
}

void processWallEvents() {
  if (!timeSynced) return;
  if (millis() - lastWallEventCheck < wallEventCheckIntervalMs) return;
  lastWallEventCheck = millis();
  time_t nowT; time(&nowT);
  unsigned long nowEpoch = (unsigned long)nowT;
  for (int i = 0; i < wallEventCount; i++) {
    WallEvent &ev = wallEvents[i];
    if (!ev.fired && ev.epoch > 0 && nowEpoch >= ev.epoch) {
      fireWallEvent(ev);
      break;
    }
  }
}

bool ackWallAlertRevision(unsigned long rev) {
  if (rev == 0 || rev == lastAckedWdAlertRevision) return true;
  String url = String(relayBaseUrl) + "/api/wd/ack_alert?token=" + relayToken + "&alert_revision=" + String(rev);
  if (httpPOSTempty(url)) {
    lastAckedWdAlertRevision = rev;
    return true;
  }
  return false;
}

bool tryConnectOneNetwork(const char* ssid, const char* password, unsigned long timeoutMs) {
  if (ssid == nullptr || strlen(ssid) == 0) return false;
  WiFi.begin(ssid, password);
  unsigned long start = millis();
  while (millis() - start < timeoutMs) {
    if (WiFi.status() == WL_CONNECTED) return true;
    delay(250);
  }
  WiFi.disconnect(true, true);
  delay(300);
  return false;
}

void stopMDNS() {
  if (mdnsActive) {
    MDNS.end();
    mdnsActive = false;
  }
}

void startFallbackAP() {
  stopMDNS();
  WiFi.mode(WIFI_AP);
  WiFi.softAP(fallbackApSSID, fallbackApPassword);
  usingFallbackAP = true;
  activeNetworkName = "AP";
  activeAddress = WiFi.softAPIP().toString();
}

void connectPreferredOrFallback() {
  WiFi.mode(WIFI_STA);
  WiFi.disconnect(true, true);
  delay(300);
  for (int i = 0; i < preferredNetworkCount; i++) {
    if (tryConnectOneNetwork(preferredNetworks[i].ssid, preferredNetworks[i].password, 8000)) {
      usingFallbackAP = false;
      activeNetworkName = preferredNetworks[i].ssid;
      activeAddress = WiFi.localIP().toString();
      if (MDNS.begin("taskdevice")) {
        MDNS.addService("http", "tcp", 80);
        mdnsActive = true;
      }
      return;
    }
  }
  startFallbackAP();
}

void syncTimeNow() {
  if (usingFallbackAP) {
    timeSynced = false;
    return;
  }

  setenv("TZ", "GMT0BST,M3.5.0/1,M10.5.0/2", 1);
  tzset();
  configTime(0, 0, "pool.ntp.org", "time.nist.gov");

  struct tm timeinfo;
  for (int i = 0; i < 12; i++) {
    if (getLocalTime(&timeinfo)) {
      timeSynced = true;
      lastTimeSync = millis();
      return;
    }
    delay(250);
  }
  timeSynced = false;
}

void printMemoryDiagnostics(const char* label) {
  Serial.print("=== MEMORY DIAG: "); Serial.print(label); Serial.println(" ===");
  Serial.print("psramFound: "); Serial.println(psramFound() ? "YES" : "NO");
  Serial.print("PSRAM size: "); Serial.println(ESP.getPsramSize());
  Serial.print("Free PSRAM: "); Serial.println(ESP.getFreePsram());
  Serial.print("Free heap: "); Serial.println(ESP.getFreeHeap());
  Serial.print("Largest free internal block: "); Serial.println(heap_caps_get_largest_free_block(MALLOC_CAP_INTERNAL));
  Serial.print("Largest free 8-bit block: "); Serial.println(heap_caps_get_largest_free_block(MALLOC_CAP_8BIT));
  Serial.print("Largest free SPIRAM block: "); Serial.println(heap_caps_get_largest_free_block(MALLOC_CAP_SPIRAM));
  Serial.println("=== MEMORY DIAG END ===");
}

bool configureSecureClient(WiFiClientSecure &client) {
  client.setInsecure();
  client.setHandshakeTimeout(30);
  Serial.println("TLS mode: INSECURE");
  return true;
}

void printTlsContext() {
  printMemoryDiagnostics("before TLS");
  time_t nowT; time(&nowT);
  Serial.print("Unix time: "); Serial.println((long)nowT);
  Serial.print("Time synced flag: "); Serial.println(timeSynced ? "YES" : "NO");
}

bool runHttpsPreflight(const String &host) {
  Serial.println("=== HTTPS PREFLIGHT START ===");
  Serial.print("WiFi.status: "); Serial.println(WiFi.status());
  Serial.print("SSID: "); Serial.println(WiFi.SSID());
  Serial.print("Local IP: "); Serial.println(WiFi.localIP());
  Serial.print("Gateway: "); Serial.println(WiFi.gatewayIP());
  Serial.print("DNS1: "); Serial.println(WiFi.dnsIP(0));
  Serial.print("DNS2: "); Serial.println(WiFi.dnsIP(1));
  Serial.print("RSSI: "); Serial.println(WiFi.RSSI());

  IPAddress resolvedIP;
  Serial.print("DNS lookup: "); Serial.println(host);
  bool dnsOk = WiFi.hostByName(host.c_str(), resolvedIP);
  Serial.print("DNS OK: "); Serial.println(dnsOk ? "YES" : "NO");
  if (!dnsOk) {
    setFault("dns", "hostByName_failed");
    Serial.println("=== HTTPS PREFLIGHT END ===");
    return false;
  }
  Serial.print("Resolved IP: "); Serial.println(resolvedIP);

  WiFiClient tcp;
  Serial.print("TCP connect to "); Serial.print(host); Serial.println(":443");
  bool tcpOk = tcp.connect(host.c_str(), 443);
  Serial.print("TCP443 OK: "); Serial.println(tcpOk ? "YES" : "NO");
  tcp.stop();
  if (!tcpOk) {
    setFault("tcp", "connect_443_failed");
    Serial.println("=== HTTPS PREFLIGHT END ===");
    return false;
  }
  Serial.println("=== HTTPS PREFLIGHT END ===");
  return true;
}

bool httpsGETAttempt(String url, String &out) {
  WiFiClientSecure client;
  configureSecureClient(client);

  HTTPClient http;
  http.setTimeout(20000);
  http.setReuse(false);

  Serial.println("HTTP begin call...");
  if (!http.begin(client, url)) {
    setFault("connection", "http_begin_failed_insecure");
    Serial.println("HTTP begin failed");
    return false;
  }

  Serial.println("HTTP GET call...");
  int code = http.GET();
  Serial.println("HTTP GET returned");
  lastHttpCode = code;
  Serial.print("HTTP CODE: "); Serial.println(code);
  if (code < 0) {
    Serial.print("HTTP error text: "); Serial.println(http.errorToString(code));
  }

  if (code != 200) {
    setFault("connection", String("https_insecure_") + String(code));
    http.end();
    return false;
  }

  out = http.getString();
  Serial.print("Payload length: "); Serial.println(out.length());
  http.end();
  lastFaultStage = "none";
  lastFaultDetail = "";
  return true;
}


bool httpsGETBinaryAttempt(String url, uint8_t *buf, size_t maxLen, size_t &outLen) {
  outLen = 0;
  WiFiClientSecure client;
  configureSecureClient(client);
  HTTPClient http;
  http.setTimeout(30000);
  http.setReuse(false);

  Serial.println("HTTP binary begin call...");
  if (!http.begin(client, url)) {
    setFault("connection", "http_binary_begin_failed");
    return false;
  }
  int code = http.GET();
  lastHttpCode = code;
  Serial.print("HTTP BINARY CODE: "); Serial.println(code);
  if (code != 200) {
    if (code < 0) { Serial.print("HTTP error text: "); Serial.println(http.errorToString(code)); }
    setFault("connection", String("https_binary_") + String(code));
    http.end();
    return false;
  }
  int len = http.getSize();
  Serial.print("HTTP BINARY SIZE: "); Serial.println(len);
  if (len <= 0 || (size_t)len > maxLen) {
    setFault("memory", String("binary_size_") + String(len));
    http.end();
    return false;
  }
  WiFiClient *stream = http.getStreamPtr();

  size_t totalRead = 0;
  unsigned long lastProgressMs = millis();
  const unsigned long binaryReadTimeoutMs = 15000UL;

  while (totalRead < (size_t)len) {
    int availableNow = stream->available();

    if (availableNow > 0) {
      size_t remaining = (size_t)len - totalRead;
      size_t toRead = remaining;

      if (toRead > (size_t)availableNow) {
        toRead = (size_t)availableNow;
      }

      // Keep each read modest; TLS streams can behave badly with huge reads.
      if (toRead > 1024) {
        toRead = 1024;
      }

      size_t n = stream->readBytes(buf + totalRead, toRead);

      if (n > 0) {
        totalRead += n;
        lastProgressMs = millis();

        Serial.print("HTTP BINARY READ PROGRESS: ");
        Serial.print(totalRead);
        Serial.print("/");
        Serial.println(len);
      }
    } else {
      delay(5);
    }

    if (millis() - lastProgressMs > binaryReadTimeoutMs) {
      Serial.println("HTTP BINARY READ TIMEOUT");
      break;
    }
  }

  Serial.print("HTTP BINARY READ: "); Serial.println(totalRead);

  if (totalRead != (size_t)len) {
    setFault("connection", "binary_short_read");
    http.end();
    return false;
  }

  outLen = totalRead;
  http.end();
  lastFaultStage = "none";
  lastFaultDetail = "";
  return true;
}

bool httpGETBinary(String url, uint8_t *buf, size_t maxLen, size_t &outLen) {
  lastHttpUrl = url;
  lastHttpMillis = millis();
  lastHttpCode = 0;
  Serial.print("HTTPS BINARY GET: "); Serial.println(url);
  if (!safeForNetwork()) {
    if (usingFallbackAP) setFault("connection", "fallback_ap");
    else if (WiFi.status() != WL_CONNECTED) setFault("connection", "wifi_not_connected");
    else setFault("connection", "display_quiet");
    return false;
  }
  printTlsContext();
  if (!runHttpsPreflight("device-b-relay.onrender.com")) return false;
  return httpsGETBinaryAttempt(url, buf, maxLen, outLen);
}

bool loadScribbleBitmap(uint32_t inkId, int targetW, int targetH) {
  targetW = constrain(targetW, 1, SCRIBBLE_MAX_W);
  targetH = constrain(targetH, 1, SCRIBBLE_MAX_H);
  ensureScribbleBuffers();
  if (!scribbleBlack || !scribbleRed) { setFault("memory", "scribble_buf_alloc"); return false; }
  size_t maskBytes = ((size_t)targetW * (size_t)targetH + 7) / 8;
  size_t maxLen = 8 + maskBytes * 2;
  uint8_t *tmp = (uint8_t*)heap_caps_malloc(maxLen, MALLOC_CAP_SPIRAM | MALLOC_CAP_8BIT);
  if (!tmp) tmp = (uint8_t*)malloc(maxLen);
  if (!tmp) {
    setFault("memory", "scribble_tmp_alloc");
    return false;
  }
  size_t got = 0;
  String url = String(relayBaseUrl) + "/api/scribble_bitmap?token=" + relayToken + "&id=" + String(inkId) + "&w=" + String(targetW) + "&h=" + String(targetH);
  bool ok = httpGETBinary(url, tmp, maxLen, got);
  if (!ok) { free(tmp); return false; }
  if (got < 8 || tmp[0] != 'S' || tmp[1] != 'C' || tmp[2] != 'B' || tmp[3] != '1') {
    free(tmp);
    setFault("scribble", "bad_header");
    return false;
  }
  int w = tmp[4] | (tmp[5] << 8);
  int h = tmp[6] | (tmp[7] << 8);
  if (w < 1 || h < 1 || w > SCRIBBLE_MAX_W || h > SCRIBBLE_MAX_H) {
    free(tmp);
    setFault("scribble", "bad_dims");
    return false;
  }
  size_t bytes = ((size_t)w * (size_t)h + 7) / 8;
  if (got != 8 + bytes * 2 || bytes > SCRIBBLE_MAX_BYTES) {
    free(tmp);
    setFault("scribble", "bad_size");
    return false;
  }
  memset(scribbleBlack, 0, SCRIBBLE_MAX_BYTES);
  memset(scribbleRed, 0, SCRIBBLE_MAX_BYTES);
  memcpy(scribbleBlack, tmp + 8, bytes);
  memcpy(scribbleRed, tmp + 8 + bytes, bytes);
  scribbleW = w;
  scribbleH = h;
  scribbleLoaded = true;
  free(tmp);
  Serial.print("SCRIBBLE LOADED: "); Serial.print(w); Serial.print("x"); Serial.println(h);
  return true;
}

int loadRemoteBitmapSlot(String endpoint, uint32_t itemId, int targetW, int targetH) {
  targetW = constrain(targetW, 1, SCRIBBLE_MAX_W);
  targetH = constrain(targetH, 1, SCRIBBLE_MAX_H);
  if (bitmapSlotCount >= MAX_BITMAP_SLOTS) { setFault("memory", "bitmap_slots_full"); return -1; }

  size_t maskBytes = ((size_t)targetW * (size_t)targetH + 7) / 8;
  size_t maxLen = 8 + maskBytes * 2;
  uint8_t *tmp = (uint8_t*)heap_caps_malloc(maxLen, MALLOC_CAP_SPIRAM | MALLOC_CAP_8BIT);
  if (!tmp) tmp = (uint8_t*)malloc(maxLen);
  if (!tmp) { setFault("memory", "bitmap_tmp_alloc"); return -1; }

  String url = String(relayBaseUrl) + endpoint + "?token=" + relayToken + "&id=" + String(itemId) + "&w=" + String(targetW) + "&h=" + String(targetH);
  size_t got = 0;
  bool ok = httpGETBinary(url, tmp, maxLen, got);
  if (!ok) { free(tmp); return -1; }
  if (got < 8 || tmp[0] != 'S' || tmp[1] != 'C' || tmp[2] != 'B' || tmp[3] != '1') {
    free(tmp); setFault("bitmap", "bad_header"); return -1;
  }
  int w = tmp[4] | (tmp[5] << 8);
  int h = tmp[6] | (tmp[7] << 8);
  if (w < 1 || h < 1 || w > SCRIBBLE_MAX_W || h > SCRIBBLE_MAX_H) {
    free(tmp); setFault("bitmap", "bad_dims"); return -1;
  }
  size_t bytes = ((size_t)w * (size_t)h + 7) / 8;
  if (got != 8 + bytes * 2 || bytes > SCRIBBLE_MAX_BYTES) {
    free(tmp); setFault("bitmap", "bad_size"); return -1;
  }

  uint8_t *black = (uint8_t*)heap_caps_malloc(bytes, MALLOC_CAP_SPIRAM | MALLOC_CAP_8BIT);
  uint8_t *red = (uint8_t*)heap_caps_malloc(bytes, MALLOC_CAP_SPIRAM | MALLOC_CAP_8BIT);
  if (!black) black = (uint8_t*)malloc(bytes);
  if (!red) red = (uint8_t*)malloc(bytes);
  if (!black || !red) {
    if (black) free(black);
    if (red) free(red);
    free(tmp);
    setFault("memory", "bitmap_slot_alloc");
    return -1;
  }

  memcpy(black, tmp + 8, bytes);
  memcpy(red, tmp + 8 + bytes, bytes);
  free(tmp);

  int slot = bitmapSlotCount++;
  bitmapSlots[slot].loaded = true;
  bitmapSlots[slot].id = itemId;
  bitmapSlots[slot].w = w;
  bitmapSlots[slot].h = h;
  bitmapSlots[slot].black = black;
  bitmapSlots[slot].red = red;
  Serial.print("BITMAP SLOT LOADED: "); Serial.print(slot); Serial.print(" id="); Serial.print(itemId); Serial.print(" "); Serial.print(w); Serial.print("x"); Serial.println(h);
  return slot;
}

bool httpGET(String url, String &out) {
  lastHttpUrl = url;
  lastHttpMillis = millis();
  lastHttpCode = 0;
  Serial.print("HTTPS GET: "); Serial.println(url);
  if (!safeForNetwork()) {
    if (usingFallbackAP) setFault("connection", "fallback_ap");
    else if (WiFi.status() != WL_CONNECTED) setFault("connection", "wifi_not_connected");
    else setFault("connection", "display_quiet");
    return false;
  }

  printTlsContext();
  if (!runHttpsPreflight("device-b-relay.onrender.com")) return false;

  Serial.println("HTTPS attempt: insecure");
  return httpsGETAttempt(url, out);
}

bool httpsPOSTAttempt(String url) {
  WiFiClientSecure client;
  configureSecureClient(client);
  HTTPClient http;
  http.setTimeout(20000);
  http.setReuse(false);
  if (!http.begin(client, url)) {
    setFault("connection", "http_post_begin_failed_insecure");
    return false;
  }
  int code = http.POST("");
  lastHttpCode = code;
  Serial.print("HTTP POST CODE: "); Serial.println(code);
  if (code < 0) {
    Serial.print("HTTP error text: "); Serial.println(http.errorToString(code));
  }
  http.end();
  if (!(code >= 200 && code < 300)) {
    setFault("connection", String("https_post_insecure_") + String(code));
    return false;
  }
  return true;
}

bool httpPOSTempty(String url) {
  lastHttpUrl = url;
  lastHttpMillis = millis();
  lastHttpCode = 0;
  Serial.print("HTTPS POST: "); Serial.println(url);
  if (!safeForNetwork()) {
    if (usingFallbackAP) setFault("connection", "fallback_ap");
    else if (WiFi.status() != WL_CONNECTED) setFault("connection", "wifi_not_connected");
    else setFault("connection", "display_quiet");
    return false;
  }

  printTlsContext();
  if (!runHttpsPreflight("device-b-relay.onrender.com")) return false;

  Serial.println("HTTPS POST attempt: insecure");
  return httpsPOSTAttempt(url);
}

bool fetchRelayMetaNow(RelayMeta &meta) {
  String payload;
  String url = String(relayBaseUrl) + "/api/meta?token=" + relayToken;
  if (!httpGET(url, payload)) return false;
  DynamicJsonDocument doc(16384);
  DeserializationError err = deserializeJson(doc, payload);
  if (err) { setFault("json", String("meta_") + err.c_str()); return false; }
  meta.pageRevision = doc["page_revision"] | 0;
  meta.pageType = doc["page_type"] | "main";
  meta.jobId = doc["job_id"] | 0;
  meta.refreshRequested = doc["refresh_requested"] | 0;
  meta.forceOTA = doc["force_ota"] | 0;
  meta.firmwareVersionFromRelay = doc["firmware_version"] | "";
  latestWdAlertRevision = doc["wd_alert_revision"] | 0;
  wdAlarmDurationSeconds = doc["wd_alarm_duration_seconds"] | wdAlarmDurationSeconds;
  unsigned long incomingMuteRevision = doc["wd_mute_revision"] | wdMuteRevision;
  if (!wdMuteRevisionInitialized) {
    lastSeenWdMuteRevision = incomingMuteRevision;
    wdMuteRevisionInitialized = true;
  }
  wdMuteRevision = incomingMuteRevision;
  JsonArray wdEvents = doc["wd_events"].as<JsonArray>();
  if (!wdEvents.isNull()) parseWallEvents(wdEvents);
  lastSuccessfulMetaMillis = millis();
  return true;
}

// Both /api/render_job and /api/wd/partner_render_job provide the same
// {"ops":[...]} format. Reuse the FULL original op decoder for both.
bool decodeRenderOps(JsonArray ops, const String &pageType) {
  if (ops.isNull()) { setFault("json", "missing_render_ops"); return false; }
  currentPageType = pageType;
  renderOpCount = 0;
  progressRegionCount = 0;
  opsDropped = 0;
  clearBitmapSlots();
  for (JsonObject op : ops) {
    String opName = op["op"] | "";

    if (opName == "progress_meta") {
      if (progressRegionCount < MAX_PROGRESS_REGIONS) {
        ProgressRegion &pr = progressRegions[progressRegionCount++];
        pr.kind = 0;
        pr.x = op["x"] | 0; pr.y = op["y"] | 0; pr.w = op["w"] | 0; pr.h = op["h"] | 0;
        pr.a = op["created"] | 0; pr.b = op["deadline"] | 0;
      }
      continue;
    }

    if (opName == "schedule_progress_meta") {
      if (progressRegionCount < MAX_PROGRESS_REGIONS) {
        ProgressRegion &pr = progressRegions[progressRegionCount++];
        pr.kind = 1;
        pr.x = op["x"] | 0; pr.y = op["y"] | 0; pr.w = op["w"] | 0; pr.h = op["h"] | 0;
        pr.a = op["gap_start"] | 0; pr.b = op["gap_end"] | 0;
      }
      continue;
    }

    if (renderOpCount >= MAX_OPS) { opsDropped++; setFault("memory", "ops_overflow"); break; }
    RenderOp &ro = renderOps[renderOpCount];
    ro.x = op["x"] | 0; ro.y = op["y"] | 0; ro.x2 = op["x1"] | op["x2"] | 0; ro.y2 = op["y1"] | op["y2"] | 0;
    ro.w = op["w"] | 0; ro.h = op["h"] | 0; ro.value = op["count"] | 0;
    String color = op["color"] | "black"; ro.color = (color == "red") ? COLOR_RED : ((color == "white") ? COLOR_WHITE : COLOR_BLACK);
    String font = op["font"] | "mono";
    if (font == "bold") ro.font = FONT_BOLD;
    else if (font == "small") ro.font = FONT_SMALL;
    else ro.font = FONT_MONO;
    const char* textVal = op["text"] | ""; strlcpy(ro.text, textVal, sizeof(ro.text));
    if (opName == "clear") ro.type = OP_CLEAR;
    else if (opName == "rect") ro.type = OP_RECT;
    else if (opName == "fill_rect") ro.type = OP_FILL_RECT;
    else if (opName == "line") { ro.type = OP_LINE; ro.x = op["x1"] | 0; ro.y = op["y1"] | 0; ro.x2 = op["x2"] | 0; ro.y2 = op["y2"] | 0; }
    else if (opName == "text") ro.type = OP_TEXT;
    else if (opName == "bar_outline") ro.type = OP_BAR_OUTLINE;
    else if (opName == "bar_fill") ro.type = OP_BAR_FILL;
    else if (opName == "urgent_border") ro.type = OP_URGENT_BORDER;
    else if (opName == "reissue_bars") ro.type = OP_REISSUE_BARS;
    else if (opName == "cross") ro.type = OP_CROSS;
    else if (opName == "dotted_rect") ro.type = OP_DOTTED_RECT;
    else if (opName == "urgent_tab") ro.type = OP_URGENT_TAB;
    else if (opName == "dotted_line") { ro.type = OP_DOTTED_LINE; ro.x = op["x1"] | 0; ro.y = op["y1"] | 0; ro.x2 = op["x2"] | 0; ro.y2 = op["y2"] | 0; }
    else if (opName == "bitmap_remote") {
      ro.type = OP_BITMAP_REMOTE;
      uint32_t inkId = op["id"] | 0;
      ro.value = -1;
      if (inkId > 0) ro.value = loadRemoteBitmapSlot("/api/scribble_bitmap", inkId, ro.w, ro.h);
    }
    else if (opName == "text_bitmap_remote") {
      ro.type = OP_TEXT_BITMAP_REMOTE;
      uint32_t textId = op["id"] | 0;
      ro.value = -1;
      if (textId > 0) ro.value = loadRemoteBitmapSlot("/api/text_bitmap", textId, ro.w, ro.h);
    }
    else { opsDropped++; continue; }
    renderOpCount++;
  }
  return renderOpCount > 0;
}

bool fetchRenderJobNow(unsigned long jobId) {
  String payload;
  String url = String(relayBaseUrl) + "/api/render_job?token=" + relayToken + "&job_id=" + String(jobId);
  if (!httpGET(url, payload)) return false;
  DynamicJsonDocument doc(65536);
  DeserializationError err = deserializeJson(doc, payload);
  if (err) { setFault("json", String("job_") + err.c_str()); return false; }
  if (!(doc["ok"] | false)) { setFault("json", "job_not_ok"); return false; }
  bool ok = decodeRenderOps(doc["payload"]["ops"].as<JsonArray>(), doc["page_type"].as<String>());
  if (ok) lastSuccessfulJobMillis = millis();
  return ok;
}



// Partner metadata and pages are read-only and are never ACKed as main WD jobs.
bool fetchPartnerMeta() {
  String payload;
  if (!httpGET(String(relayBaseUrl) + "/api/wd/partner_meta?token=" + relayToken, payload)) return false;
  DynamicJsonDocument doc(8192);
  if (deserializeJson(doc, payload) || !(doc["ok"] | false)) {
    setFault("partner", "bad_partner_meta"); return false;
  }
  for (int i = 1; i <= 3; ++i) partnerEnabled[i] = false;
  JsonArray pages = doc["pages"].as<JsonArray>();
  for (JsonObject obj : pages) {
    int id = obj["id"] | 0;
    if (id >= 1 && id <= 3) partnerEnabled[id] = obj["enabled"] | false;
  }
  lastPartnerRevision = doc["partner_revision"] | 0UL;
  partnerPendingFromRelay = doc["partner_prompt_pending"] | 0;
  if (partnerPendingFromRelay < 0) partnerPendingFromRelay = 0;
  if (!partnerMetaReady) {
    // NVS prevents old, unacknowledged prompts from vibrating on every boot.
    lastPartnerPromptPending = prefs.getInt("pend", 0);
    partnerMetaReady = true;
  }
  if (partnerPendingFromRelay > lastPartnerPromptPending) {
    pendingPartnerNotification = true;
    Serial.printf("PARTNER: pending prompts increased %d -> %d\n", lastPartnerPromptPending, partnerPendingFromRelay);
  }
  if (partnerPendingFromRelay < lastPartnerPromptPending) pendingPartnerNotification = false;
  lastPartnerPromptPending = partnerPendingFromRelay;
  prefs.putInt("pend", lastPartnerPromptPending);
  lastPartnerPoll = millis();
  Serial.printf("PARTNER META rev=%lu pending=%d enabled=%d,%d,%d\n",
                lastPartnerRevision, partnerPendingFromRelay,
                partnerEnabled[1], partnerEnabled[2], partnerEnabled[3]);
  return true;
}

// Inspect rendered partner pages to locate the actual partner whose submitted
// task has prompt=1 AND acknowledged=0. Relay encodes these as red 'PROMPT'.
int findPromptPartner() {
  for (int id = 1; id <= 3; ++id) {
    if (!partnerEnabled[id]) continue;
    String payload;
    String url = String(relayBaseUrl) + "/api/wd/partner_render_job?token=" + relayToken + "&partner=" + String(id);
    if (!httpGET(url, payload)) continue;
    DynamicJsonDocument doc(16384);
    if (deserializeJson(doc, payload)) continue;
    JsonArray ops = doc["payload"]["ops"].as<JsonArray>();
    for (JsonObject op : ops) {
      const char* txt = op["text"] | "";
      if (strcmp(txt, "PROMPT") == 0) return id;
    }
  }
  return 0;
}

bool fetchPartnerRender(int partnerId, bool popup) {
  if (partnerId < 1 || partnerId > 3 || !partnerEnabled[partnerId]) return false;
  String payload;
  String url = String(relayBaseUrl) + "/api/wd/partner_render_job?token=" + relayToken + "&partner=" + String(partnerId);
  if (!httpGET(url, payload)) return false;
  DynamicJsonDocument doc(16384);
  if (deserializeJson(doc, payload) || !(doc["ok"] | false)) {
    setFault("partner", "bad_partner_render_job"); return false;
  }
  String pageType = doc["payload"]["page_type"] | "partner";
  if (!decodeRenderOps(doc["payload"]["ops"].as<JsonArray>(), pageType)) return false;
  if (popup && renderOpCount <= MAX_OPS - 2) {
    RenderOp &bg = renderOps[renderOpCount++];
    memset(&bg, 0, sizeof(bg));
    bg.type = OP_FILL_RECT; bg.x = 580; bg.y = 5; bg.w = 205; bg.h = 43; bg.color = COLOR_RED;
    RenderOp &txt = renderOps[renderOpCount++];
    memset(&txt, 0, sizeof(txt));
    txt.type = OP_TEXT; txt.x = 600; txt.y = 32; txt.color = COLOR_WHITE;
    txt.font = FONT_BOLD; strlcpy(txt.text, "NEW PROMPT", sizeof(txt.text));
  }
  Serial.printf("PARTNER: fetched page %d, %d ops, popup=%d\n", partnerId, renderOpCount, (int)popup);
  return true;
}

void requestNextPartnerPage() { partnerCycleRequested = true; }
void requestMainPage() {
  partnerCycleRequested = false;
  partnerReturnRequested = true;
  pendingPartnerNotification = false;
  partnerBuzzActive = false;
  if (!activeWallAlarm) setHaptic(false);
}

void servicePartnerHaptic() {
  if (!partnerBuzzActive) return;
  if (activeWallAlarm) {
    partnerBuzzActive = false;
    return;
  }
  unsigned long elapsed = millis() - partnerBuzzStartMs;
  if (elapsed >= partnerBuzzMs) {
    partnerBuzzActive = false;
    setHaptic(false);
    Serial.println("PARTNER haptic complete");
    return;
  }
  unsigned long cycle = partnerBuzzOnMs + partnerBuzzOffMs;
  setHaptic((elapsed % cycle) < partnerBuzzOnMs);
}

void servicePartnerPages() {
  // Don't block the main loop with TLS during the timed vibration pattern;
  // otherwise an ON interval could last an entire HTTP timeout.
  if (partnerBuzzActive || activeWallAlarm || wallAlarmDueSoon() || refreshInProgress || displayBusyPhase) return;
  if (deviceState != STATE_IDLE || !safeForNetwork()) return;

  bool dueForMeta = !partnerMetaReady || (millis() - lastPartnerPoll >= partnerPollMs);
  if (dueForMeta || partnerCycleRequested) {
    if (!fetchPartnerMeta()) { lastPartnerPoll = millis(); return; }
  }

  if (partnerReturnRequested) {
    partnerReturnRequested = false;
    requestedPartnerPage = 0;
    // Re-download rather than use the partner ops from the shared render cache.
    RelayMeta meta;
    if (!fetchRelayMetaNow(meta)) { partnerReturnRequested = true; return; }
    latestMeta = meta;
    targetJobId = meta.jobId;
    if (targetJobId == 0 || !fetchRenderJobNow(targetJobId)) { partnerReturnRequested = true; return; }
    if (updateDisplayFromRenderOps()) {
      activePartnerPage = 0;
      displayedPartnerRevision = 0;
      renderJobQueued = false;
      // Do not reset lastAckedJobId on a manual refresh.
      Serial.println("PARTNER: returned to main page");
    } else partnerReturnRequested = true;
    return;
  }

  if (partnerCycleRequested) {
    partnerCycleRequested = false;
    int next = 0;
    for (int i = activePartnerPage + 1; i <= 3; ++i) {
      if (partnerEnabled[i]) { next = i; break; }
    }
    if (next == 0) { requestMainPage(); return; }
    requestedPartnerPage = next;
    partnerRefreshRequested = true;
    partnerPopupRequested = false;
    Serial.printf("PARTNER: manual next -> %d\n", next);
  }

  // A notification can arrive while showing a regular page or another partner.
  if (pendingPartnerNotification && !partnerRefreshRequested) {
    int promptOwner = findPromptPartner();
    if (promptOwner == 0) {
      // Acknowledged between metadata and fetch, or a more-than-10 task page.
      pendingPartnerNotification = false;
    } else {
      requestedPartnerPage = promptOwner;
      partnerRefreshRequested = true;
      partnerPopupRequested = true;
      pendingPartnerNotification = false;
      Serial.printf("PARTNER: popup for partner %d\n", promptOwner);
    }
  }
  if (activePartnerPage > 0 && lastPartnerRevision != displayedPartnerRevision && !partnerRefreshRequested) {
    if (partnerEnabled[activePartnerPage]) {
      requestedPartnerPage = activePartnerPage;
      partnerRefreshRequested = true;
    } else requestMainPage();
  }

  if (!partnerRefreshRequested) return;
  if (requestedPartnerPage < 1 || requestedPartnerPage > 3) { partnerRefreshRequested = false; return; }
  int candidate = requestedPartnerPage;
  bool popup = partnerPopupRequested;
  if (!fetchPartnerRender(candidate, popup)) return;  // Retry on next idle loop.
  if (!updateDisplayFromRenderOps()) return;
  activePartnerPage = candidate;
  displayedPartnerRevision = lastPartnerRevision;
  partnerRefreshRequested = false;
  partnerPopupRequested = false;
  renderJobQueued = false;
  if (popup) {
    partnerBuzzStartMs = millis();
    partnerBuzzActive = true;
    Serial.println("PARTNER: strong haptic started");
  }
}


bool ackCurrentJob(unsigned long jobId) {
  String url = String(relayBaseUrl) + "/api/ack_job?token=" + relayToken + "&job_id=" + String(jobId);
  bool ok = httpPOSTempty(url);
  if (ok) lastSuccessfulAckMillis = millis();
  return ok;
}

uint16_t mapColor(uint8_t colorCode) {
  if (colorCode == COLOR_RED) return GxEPD_RED;
  if (colorCode == COLOR_WHITE) return GxEPD_WHITE;
  return GxEPD_BLACK;
}

void applyFont(uint8_t fontCode) {
  display.setTextSize(1);
  if (fontCode == FONT_BOLD) {
    display.setFont(&FreeMonoBold9pt7b);
  } else if (fontCode == FONT_SMALL) {
    // Built-in 5x7 Adafruit_GFX font. This uses no extra font file and is
    // substantially smaller than FreeMono9pt, so it is suitable for calendar cells.
    display.setFont(NULL);
  } else {
    display.setFont(&FreeMono9pt7b);
  }
}


void drawDottedLine(int x1, int y1, int x2, int y2, uint16_t color, int dash, int gap) {
  if (x1 == x2) {
    int yStart = min(y1, y2);
    int yEnd = max(y1, y2);
    for (int y = yStart; y <= yEnd; y += dash + gap) {
      display.drawLine(x1, y, x2, min(y + dash, yEnd), color);
    }
  } else if (y1 == y2) {
    int xStart = min(x1, x2);
    int xEnd = max(x1, x2);
    for (int x = xStart; x <= xEnd; x += dash + gap) {
      display.drawLine(x, y1, min(x + dash, xEnd), y2, color);
    }
  } else {
    display.drawLine(x1, y1, x2, y2, color);
  }
}

void drawDottedRect(const RenderOp &ro) {
  uint16_t c = mapColor(ro.color);
  drawDottedLine(ro.x, ro.y, ro.x + ro.w, ro.y, c);
  drawDottedLine(ro.x, ro.y + ro.h, ro.x + ro.w, ro.y + ro.h, c);
  drawDottedLine(ro.x, ro.y, ro.x, ro.y + ro.h, c);
  drawDottedLine(ro.x + ro.w, ro.y, ro.x + ro.w, ro.y + ro.h, c);
}

void drawUrgentTab(const RenderOp &ro) {
  int s = ro.value > 0 ? ro.value : min(ro.w, ro.h);
  if (s <= 0) s = 10;
  uint16_t c = mapColor(ro.color);
  // Filled right-angle triangle in top-right corner. Draw scan lines for broad GxEPD2 compatibility.
  for (int i = 0; i < s; i++) {
    display.drawLine(ro.x + ro.w - i, ro.y, ro.x + ro.w, ro.y + i, c);
  }
}


void drawLoadedScribbleBitmap(int16_t x0, int16_t y0, int16_t w, int16_t h) {
  if (!scribbleLoaded || scribbleW <= 0 || scribbleH <= 0) {
    display.setFont();
    display.setTextColor(GxEPD_BLACK);
    display.setCursor(x0 + 8, y0 + 20);
    display.print("scribble not loaded");
    return;
  }
  int drawW = min((int)w, scribbleW);
  int drawH = min((int)h, scribbleH);
  int totalW = scribbleW;
  for (int yy = 0; yy < drawH; yy++) {
    int rowBase = yy * totalW;
    for (int xxByte = 0; xxByte < (drawW + 7) / 8; xxByte++) {
      int xx0 = xxByte * 8;
      uint8_t bByte = 0;
      uint8_t rByte = 0;
      for (int bit = 0; bit < 8; bit++) {
        int xx = xx0 + bit;
        if (xx >= drawW) break;
        int bitIndex = rowBase + xx;
        uint8_t mask = (0x80 >> (bitIndex % 8));
        size_t bi = bitIndex / 8;
        if (scribbleBlack[bi] & mask) bByte |= (0x80 >> bit);
        if (scribbleRed[bi] & mask) rByte |= (0x80 >> bit);
      }
      if (bByte == 0 && rByte == 0) continue;
      for (int bit = 0; bit < 8; bit++) {
        int xx = xx0 + bit;
        if (xx >= drawW) break;
        uint8_t bitMask = 0x80 >> bit;
        if (rByte & bitMask) display.drawPixel(x0 + xx, y0 + yy, GxEPD_RED);
        else if (bByte & bitMask) display.drawPixel(x0 + xx, y0 + yy, GxEPD_BLACK);
      }
    }
  }
}


void drawBitmapSlot(int slot, int16_t x0, int16_t y0, int16_t w, int16_t h) {
  if (slot < 0 || slot >= bitmapSlotCount || !bitmapSlots[slot].loaded || !bitmapSlots[slot].black || !bitmapSlots[slot].red) {
    display.setFont();
    display.setTextColor(GxEPD_BLACK);
    display.setCursor(x0 + 4, y0 + 12);
    display.print("bitmap not loaded");
    return;
  }
  BitmapSlot &bs = bitmapSlots[slot];
  int drawW = min((int)w, (int)bs.w);
  int drawH = min((int)h, (int)bs.h);
  int totalW = bs.w;
  for (int yy = 0; yy < drawH; yy++) {
    int rowBase = yy * totalW;
    for (int xx = 0; xx < drawW; xx++) {
      int bitIndex = rowBase + xx;
      uint8_t mask = (0x80 >> (bitIndex % 8));
      size_t bi = bitIndex / 8;
      if (bs.red[bi] & mask) display.drawPixel(x0 + xx, y0 + yy, GxEPD_RED);
      else if (bs.black[bi] & mask) display.drawPixel(x0 + xx, y0 + yy, GxEPD_BLACK);
    }
  }
}

void executeRenderOpsOnce() {
  for (int i = 0; i < renderOpCount; i++) {
    RenderOp &ro = renderOps[i];
    switch (ro.type) {
      case OP_CLEAR: display.fillScreen(mapColor(ro.color)); break;
      case OP_RECT: display.drawRect(ro.x, ro.y, ro.w, ro.h, mapColor(ro.color)); break;
      case OP_FILL_RECT: display.fillRect(ro.x, ro.y, ro.w, ro.h, mapColor(ro.color)); break;
      case OP_LINE: display.drawLine(ro.x, ro.y, ro.x2, ro.y2, mapColor(ro.color)); break;
      case OP_TEXT:
        applyFont(ro.font); display.setTextColor(mapColor(ro.color)); display.setCursor(ro.x, ro.y); display.print(ro.text); display.setTextColor(GxEPD_BLACK); break;
      case OP_BAR_OUTLINE: display.drawRect(ro.x, ro.y, ro.w, ro.h, mapColor(ro.color)); break;
      case OP_BAR_FILL: if (ro.w > 0 && ro.h > 0) display.fillRect(ro.x, ro.y, ro.w, ro.h, mapColor(ro.color)); break;
      case OP_URGENT_BORDER:
        display.drawRect(ro.x, ro.y, ro.w, ro.h, GxEPD_RED); display.drawRect(ro.x + 1, ro.y + 1, ro.w - 2, ro.h - 2, GxEPD_RED); break;
      case OP_REISSUE_BARS: {
        int segments = 5; int count = ro.value; if (count > segments) count = segments; if (count < 0) count = 0;
        for (int s = 0; s < segments; s++) { int sy = ro.y + (segments - s - 1) * 8; if (s < count) display.fillRect(ro.x, sy, 6, 6, GxEPD_BLACK); else display.drawRect(ro.x, sy, 6, 6, GxEPD_BLACK); }
        break;
      }
      case OP_CROSS:
        display.drawLine(ro.x - 3, ro.y - 3, ro.x + 3, ro.y + 3, mapColor(ro.color));
        display.drawLine(ro.x - 3, ro.y + 3, ro.x + 3, ro.y - 3, mapColor(ro.color));
        break;
      case OP_DOTTED_RECT:
        drawDottedRect(ro);
        break;
      case OP_URGENT_TAB:
        drawUrgentTab(ro);
        break;
      case OP_DOTTED_LINE:
        drawDottedLine(ro.x, ro.y, ro.x2, ro.y2, mapColor(ro.color));
        break;
      case OP_BITMAP_REMOTE:
        drawBitmapSlot(ro.value, ro.x, ro.y, ro.w, ro.h);
        break;
      case OP_TEXT_BITMAP_REMOTE:
        drawBitmapSlot(ro.value, ro.x, ro.y, ro.w, ro.h);
        break;
      default: break;
    }
    if ((i % 12) == 0) delay(1);
  }
}

void renderCurrentOpsPaged() {
  display.setFullWindow();
  display.firstPage();
  do {
    executeRenderOpsOnce();
    drawDynamicProgressFillsOnce();
  } while (display.nextPage());
}

float progressFraction(const ProgressRegion &r) {
  if (!timeSynced) return -1.0f;
  if (r.kind == 0) {
    if (r.b <= r.a) return 1.0f;
    time_t nowT; time(&nowT);
    float frac = (float)(nowT - (time_t)r.a) / (float)((time_t)r.b - (time_t)r.a);
    if (frac < 0.0f) frac = 0.0f;
    if (frac > 1.0f) frac = 1.0f;
    return frac;
  }
  int gapStart = (int)r.a;
  int gapEnd = (int)r.b;
  if (gapEnd <= gapStart) return 1.0f;
  time_t nowT; time(&nowT);
  struct tm *tmNow = localtime(&nowT);
  if (!tmNow) return -1.0f;
  int nowMins = tmNow->tm_hour * 60 + tmNow->tm_min;
  float frac = (float)(nowMins - gapStart) / (float)(gapEnd - gapStart);
  if (frac < 0.0f) frac = 0.0f;
  if (frac > 1.0f) frac = 1.0f;
  return frac;
}

void drawDynamicProgressFillsOnce() {
  if (currentPageType != "main") return;
  if (progressRegionCount <= 0) return;
  if (!timeSynced) return;

  for (int i = 0; i < progressRegionCount; i++) {
    const ProgressRegion &pr = progressRegions[i];
    float frac = progressFraction(pr);
    if (frac < 0.0f) continue;
    int fill = (int)(frac * pr.w);
    if (fill < 0) fill = 0;
    if (fill > pr.w) fill = pr.w;
    if (fill > 0) {
      display.fillRect(pr.x, pr.y, fill, pr.h, GxEPD_BLACK);
    }
  }
}

bool updateDisplayFromRenderOps() {
  if (refreshInProgress || displayBusyPhase) {
    setFault("render", "refresh_already_active");
    return false;
  }

  refreshInProgress = true;
  displayBusyPhase = true;

  Serial.println("DISPLAY RENDER START");
  Serial.print("OPS TO RENDER: ");
  Serial.println(renderOpCount);

  displayWake();
  Serial.printf("DISPLAY BUSY before init=%d\n", digitalRead(BUSY));
  Serial.println("DISPLAY INIT (Waveshare short RST 2 ms)");
  display.init(115200, true, 2, false); // EXACT working standalone 2 ms reset, Waveshare reset circuit
  delay(300);

  // Do not perform an external BUSY wait before firstPage().
  // GxEPD2 handles BUSY internally during firstPage()/nextPage().
  // The explicit pre-render BUSY check caused false BUSY_TIMEOUT aborts
  // before any drawing reached the panel.
  Serial.println("DISPLAY FIRSTPAGE START");
  renderCurrentOpsPaged();
  Serial.println("DISPLAY RENDER COMPLETE");

  displaySleep();

  lastTimedMainRefresh = millis();
  lastRenderMillis = millis();

  displayBusyPhase = false;
  refreshInProgress = false;
  return true;
}

void updateBootStatusScreen(const String &line1, const String &line2) {
  // Clean scheduler rule: routine faults are NOT drawn to the e-paper.
  // Use serial/local web diagnostics instead. This prevents display faults
  // from cascading into network/TLS failures during boot or retry loops.
  Serial.print("STATUS: ");
  Serial.print(line1);
  if (line2.length() > 0) {
    Serial.print(" | ");
    Serial.print(line2);
  }
  Serial.println();
}

String stateName() {
  switch (deviceState) {
    case STATE_IDLE: return "IDLE";
    case STATE_POLL_META: return "POLL_META";
    case STATE_FETCH_JOB: return "FETCH_JOB";
    case STATE_RENDER_JOB: return "RENDER_JOB";
    case STATE_ACK_JOB: return "ACK_JOB";
    case STATE_COOLDOWN: return "COOLDOWN";
  }
  return "UNKNOWN";
}

String localWebpage() {
  String page = "<html><body><meta name='viewport' content='width=device-width, initial-scale=1'>";
  page += "<h2>"; page += BUILD_VERSION; page += "</h2>";
  page += "<p>Mode: "; page += usingFallbackAP ? "Fallback AP" : "Preferred WiFi";
  page += "<br>Network: "; page += activeNetworkName;
  page += "<br>Address: "; page += activeAddress;
  if (mdnsActive) page += "<br>mDNS: taskdevice.local";
  page += "<br>Current page: "; page += currentPageType;
  page += "<br>State: "; page += stateName();
  page += "<br>Refresh in progress: "; page += refreshInProgress ? "yes" : "no";
  page += "<br>Display busy phase: "; page += displayBusyPhase ? "yes" : "no";
  page += "<br>Display quiet ms left: ";
  page += String(millis() < displayQuietUntil ? (displayQuietUntil - millis()) : 0);
  page += "<br>Queued: "; page += renderJobQueued ? "yes" : "no";
  page += "<br>Target job: "; page += String(targetJobId);
  page += "<br>Last acked job: "; page += String(lastAckedJobId);
  page += "</p>";
  page += "<h3>Diagnostics</h3><p>Fault: "; page += lastFaultStage; page += " / "; page += lastFaultDetail;
  page += "<br>HTTP code: "; page += String(lastHttpCode);
  page += "<br>Last URL: "; page += lastHttpUrl;
  page += "<br>WiFi status: "; page += String((int)WiFi.status());
  page += "<br>RSSI: "; page += String(WiFi.status() == WL_CONNECTED ? WiFi.RSSI() : 0);
  page += "<br>Free heap: "; page += String(ESP.getFreeHeap());
  page += "<br>Free PSRAM: "; page += String(ESP.getFreePsram());
  page += "<br>Ops loaded: "; page += String(renderOpCount);
  page += "<br>Ops dropped: "; page += String(opsDropped);
  page += "</p>";
  page += "<form action='/refresh'><input type='submit' value='Refresh Device'></form>";
  page += "<form action='/fetch_now'><input type='submit' value='Fetch Relay Now'></form>";
  page += "<form action='/retry_wifi'><input type='submit' value='Retry WiFi'></form>";
  page += "<form action='/partner_next'><input type='submit' value='Next partner page (long press)'></form>";
  page += "<form action='/main'><input type='submit' value='Main page (short press)'></form>";
  page += "<form action='/haptic_test'><input type='submit' value='Test haptic (15 seconds)'></form>";
  page += "<p>Partner visible: "; page += String(activePartnerPage);
  page += "<br>Partner rev: "; page += String(lastPartnerRevision);
  page += "<br>Partner prompts: "; page += String(partnerPendingFromRelay);
  page += "<br>Partner haptic: "; page += partnerBuzzActive ? "on" : "off";
  page += "</p>";
  page += "</body></html>";
  return page;
}

void handleRoot() { server.send(200, "text/html", localWebpage()); }
void handleRefresh() {
  if (refreshInProgress || displayBusyPhase || millis() < displayQuietUntil) {
    renderJobQueued = true;
  } else {
    if (targetJobId == 0) deviceState = STATE_POLL_META;
    else renderJobQueued = true;
  }
  server.sendHeader("Location", "/"); server.send(303);
}
void handleFetchNow() {
  if (!refreshInProgress && !displayBusyPhase && millis() >= displayQuietUntil) {
    deviceState = STATE_POLL_META;
  }
  server.sendHeader("Location", "/");
  server.send(303);
}
void handleRetryWiFi() { reconnectPreferredIfNeeded(true); server.sendHeader("Location", "/"); server.send(303); }

void handlePartnerNextWeb() { requestNextPartnerPage(); server.sendHeader("Location", "/"); server.send(303); }
void handleMainWeb() { requestMainPage(); server.sendHeader("Location", "/"); server.send(303); }
void handleHapticTestWeb() {
  if (!activeWallAlarm) {
    partnerBuzzStartMs = millis();
    partnerBuzzActive = true;
    Serial.println("HAPTIC manual test started");
  }
  server.sendHeader("Location", "/"); server.send(303);
}



void reconnectPreferredIfNeeded(bool force) {
  if (!force && (millis() - lastWifiRetry < wifiRetryInterval)) return;
  lastWifiRetry = millis();
  if (!force && !usingFallbackAP && WiFi.status() == WL_CONNECTED) return;

  Serial.println("WIFI RETRY START");
  stopMDNS();
  WiFi.mode(WIFI_STA);
  WiFi.disconnect(true, true);
  delay(300);
  for (int i = 0; i < preferredNetworkCount; i++) {
    if (tryConnectOneNetwork(preferredNetworks[i].ssid, preferredNetworks[i].password, 8000)) {
      usingFallbackAP = false;
      activeNetworkName = preferredNetworks[i].ssid;
      activeAddress = WiFi.localIP().toString();
      if (MDNS.begin("taskdevice")) {
        MDNS.addService("http", "tcp", 80);
        mdnsActive = true;
      }
      setFault("none", "");
      Serial.print("WIFI RETRY OK: "); Serial.println(activeAddress);
      syncTimeNow();
      return;
    }
  }
  setFault("connection", "wifi_retry_failed");
  startFallbackAP();
}

void handleButtonRefresh() {
  // Debounce + genuine short/long differentiation. Previously every LOW sample
  // triggered another refresh each 1.2s, making a long press impossible.
  static bool pressed = false;
  static bool handledLong = false;
  static unsigned long pressStart = 0;
  static unsigned long lastEdge = 0;
  bool down = digitalRead(REFRESH_BUTTON) == LOW;
  unsigned long now = millis();
  if (down && !pressed && now - lastEdge >= 50) {
    pressed = true; handledLong = false; pressStart = now; lastEdge = now;
  }
  if (pressed && down && !handledLong && now - pressStart >= buttonLongMs) {
    handledLong = true;
    if (activeWallAlarm) {
      endActiveWallAlarm("button_long");
    } else {
      Serial.println("BUTTON long: cycle WD partner pages");
      requestNextPartnerPage();
    }
  }
  if (!down && pressed && now - lastEdge >= 50) {
    pressed = false; lastEdge = now;
    if (!handledLong) {
      if (activeWallAlarm) {
        endActiveWallAlarm("button_short");
      } else {
        Serial.println("BUTTON short: main WD refresh");
        requestMainPage();
      }
    }
  }
}

void runStateMachine() {
  // While an alarm is active, normal render/fetch work is blocked. Metadata polling
  // is still allowed so the relay-side mute button can be received.
  if (activeWallAlarm) {
    if (safeForNetwork() && millis() - lastAlarmMetaPoll > alarmMetaPollIntervalMs) {
      // A TLS request may take several seconds. Never leave the MOSFET gate
      // HIGH while the loop is blocked in networking.
      setHaptic(false);
      RelayMeta alarmMeta;
      fetchRelayMetaNow(alarmMeta);
      lastAlarmMetaPoll = millis();
      activeWallAlarmStepMillis = 0; // Re-start pattern at ON edge afterwards.
    }
    return;
  }
  if (partnerBuzzActive) return; // Preserve timed ON/OFF pulses; defer HTTP.

  switch (deviceState) {
    case STATE_IDLE:
      // Physical navigation takes priority over queued normal page updates.
      // Partner service runs immediately after the state-machine step.
      if (partnerCycleRequested || partnerReturnRequested || partnerRefreshRequested || pendingPartnerNotification) break;
      // Do not start network/render work in the final countdown window. This
      // prevents a long e-paper refresh from being launched shortly before alarm time.
      if (wallAlarmDueSoon()) {
        break;
      }
      // Network manager: poll only when display is fully idle and post-display quiet period has expired.
      if (safeForNetwork() && (millis() - lastMetaPoll > metaPollInterval)) {
        deviceState = STATE_POLL_META;
      }
      else if (safeForNetwork() && renderJobQueued && targetJobId > 0 &&
               activePartnerPage == 0 && requestedPartnerPage == 0 && !partnerReturnRequested) {
        deviceState = STATE_FETCH_JOB;
      }
      break;

    case STATE_POLL_META:
      // Network phase only. No display calls here.
      if (!safeForNetwork() || wallAlarmDueSoon()) {
        deviceState = STATE_IDLE;
        break;
      }
      if (fetchRelayMetaNow(latestMeta)) {
        Serial.println("POLL META OK");
        if (latestWdAlertRevision > 0) ackWallAlertRevision(latestWdAlertRevision);
        if (latestMeta.jobId > lastAckedJobId || latestMeta.refreshRequested) {
          targetJobId = latestMeta.jobId;
          // Partner pages are manually selected. Defer normal jobs until the
          // user short-presses to return to the main WD page.
          if (activePartnerPage == 0 && requestedPartnerPage == 0) renderJobQueued = true;
        }
        // OTA intentionally removed. force_ota from relay is ignored.
      } else {
        Serial.println("POLL META FAIL");
        if (lastFaultStage == "none") setFault("connection", "meta_fetch_failed");
      }
      lastMetaPoll = millis();
      deviceState = STATE_IDLE;
      break;

    case STATE_FETCH_JOB:
      // Network phase only. A successful fetch populates the local render cache.
      if (!safeForNetwork() || wallAlarmDueSoon()) {
        deviceState = STATE_IDLE;
        break;
      }
      if (targetJobId > 0 && fetchRenderJobNow(targetJobId)) {
        Serial.print("FETCH JOB OK: ");
        Serial.println(targetJobId);
        deviceState = STATE_RENDER_JOB;
      } else {
        Serial.println("FETCH JOB FAIL");
        if (lastFaultStage == "none") setFault("fetch", "job_fetch_failed");
        renderJobQueued = false;
        deviceState = STATE_IDLE;
      }
      break;

    case STATE_RENDER_JOB:
      // Display phase only. No HTTP/JSON/WiFi calls inside updateDisplayFromRenderOps().
      if (wallAlarmDueSoon()) {
        deviceState = STATE_IDLE;
        break;
      }
      if (!refreshInProgress && !displayBusyPhase && renderOpCount > 0) {
        if (updateDisplayFromRenderOps()) {
          deviceState = STATE_ACK_JOB;
        } else {
          // Do not ACK a job that did not render.
          deviceState = STATE_IDLE;
        }
      } else {
        setFault("render", "no_ops_or_busy");
        deviceState = STATE_IDLE;
      }
      break;

    case STATE_ACK_JOB:
      // Network phase after display quiet period. Do not fail ACK just because
      // the e-paper has only just been powered down.
      if (!safeForNetwork()) {
        // Stay in ACK state until safe, but keep serving the local web page.
        break;
      }
      if (ackCurrentJob(targetJobId)) {
        lastAckedJobId = targetJobId;
        renderJobQueued = false;
        Serial.print("ACK JOB OK: ");
        Serial.println(targetJobId);
      } else {
        Serial.println("ACK JOB FAIL");
        setFault("connection", "ack_failed");
      }
      deviceState = STATE_COOLDOWN;
      break;

    case STATE_COOLDOWN:
      delay(100);
      deviceState = STATE_IDLE;
      break;
  }
}


void ensureScribbleBuffers() {
  if (!scribbleBlack) scribbleBlack = (uint8_t*)heap_caps_malloc(SCRIBBLE_MAX_BYTES, MALLOC_CAP_SPIRAM | MALLOC_CAP_8BIT);
  if (!scribbleRed) scribbleRed = (uint8_t*)heap_caps_malloc(SCRIBBLE_MAX_BYTES, MALLOC_CAP_SPIRAM | MALLOC_CAP_8BIT);
  if (!scribbleBlack) scribbleBlack = (uint8_t*)malloc(SCRIBBLE_MAX_BYTES);
  if (!scribbleRed) scribbleRed = (uint8_t*)malloc(SCRIBBLE_MAX_BYTES);
  if (scribbleBlack) memset(scribbleBlack, 0, SCRIBBLE_MAX_BYTES);
  if (scribbleRed) memset(scribbleRed, 0, SCRIBBLE_MAX_BYTES);
  Serial.print("Scribble buffers: ");
  Serial.print(scribbleBlack ? "black OK" : "black FAIL");
  Serial.print(" / ");
  Serial.println(scribbleRed ? "red OK" : "red FAIL");
}

void setup() {
  Serial.begin(115200);
  delay(400);
  Serial.println();
  Serial.print("BOOT: "); Serial.println(BUILD_VERSION);
  ensureScribbleBuffers();
  printMemoryDiagnostics("boot");

  // Initialise output levels before enabling any haptic power drivers.
  if (PWR_PIN >= 0) {
    pinMode(PWR_PIN, OUTPUT);
    digitalWrite(PWR_PIN, LOW);
  }
  // Drive gate LOW at start. The external pull-down is still necessary while booting.
  pinMode(HAPTIC_PIN, OUTPUT);
  setHaptic(false);
  pinMode(REFRESH_BUTTON, INPUT_PULLUP);
  prefs.begin("wdpartner", false);

  // GxEPD2 receives CS/DC/RST/BUSY in its constructor, but clock and data
  // come from the SPI bus. Initialise them explicitly as in the PD firmware.
  // ESP32-S3 variant defaults are often already 12/11, but not guaranteed.
  pinMode(BUSY, INPUT); // match confirmed-working standalone test; no pull resistor
  SPI.begin(EPD_SCK, -1, EPD_MOSI, CS);
  Serial.printf("WD SPI SCK=%d MOSI=%d CS=%d DC=%d RST=%d BUSY=%d\n",
                EPD_SCK, EPD_MOSI, CS, DC, RST, BUSY);
  Serial.printf("WD refresh GPIO=%d (RIGHT, switch to GND), haptic MOSFET GPIO=%d (RIGHT, active-high), panel PWR=%s\n",
                REFRESH_BUTTON, HAPTIC_PIN,
                PWR_PIN >= 0 ? "enabled" : "absent (direct 3V3)");

  // Local server is started regardless of relay success so diagnostics are available.
  connectPreferredOrFallback();
  Serial.print("WIFI MODE: ");
  Serial.println(usingFallbackAP ? "Fallback AP" : "Preferred WiFi");
  Serial.print("ADDRESS: ");
  Serial.println(activeAddress);

  server.on("/", handleRoot);
  server.on("/refresh", handleRefresh);
  server.on("/fetch_now", handleFetchNow);
  server.on("/retry_wifi", handleRetryWiFi);
  server.on("/partner_next", handlePartnerNextWeb);
  server.on("/main", handleMainWeb);
  server.on("/haptic_test", handleHapticTestWeb);
  server.begin();
  Serial.println("WEB SERVER STARTED");

  if (!usingFallbackAP) {
    syncTimeNow();
  }

  // Clean scheduler rule: do not draw boot/fault screens before networking.
  // Fetch first; render only after a complete job has been cached.
  if (safeForNetwork() && fetchRelayMetaNow(latestMeta)) {
    Serial.println("META OK");
    if (latestWdAlertRevision > 0) ackWallAlertRevision(latestWdAlertRevision);
    targetJobId = latestMeta.jobId;
    if (targetJobId > 0 && fetchRenderJobNow(targetJobId)) {
      Serial.print("JOB FETCH OK: ");
      Serial.println(targetJobId);
      deviceState = STATE_RENDER_JOB;
      renderJobQueued = true;
    } else {
      Serial.println("BOOT JOB FETCH FAIL OR NO JOB");
      deviceState = STATE_IDLE;
    }
  } else {
    Serial.println("BOOT META FETCH SKIPPED/FAILED");
    // Leave the previous e-paper image intact. Diagnostics are available via serial/local web.
    deviceState = STATE_IDLE;
  }

  lastMetaPoll = millis();
  lastTimedMainRefresh = millis();
}

void loop() {
  server.handleClient();

  if (!partnerBuzzActive && !usingFallbackAP && (millis() - lastTimeSync > timeSyncInterval)) {
    syncTimeNow();
  }

  if (!partnerBuzzActive && !refreshInProgress && !displayBusyPhase && millis() >= displayQuietUntil) {
    reconnectPreferredIfNeeded(false);
  }
  handleButtonRefresh();
  serviceActiveWallAlarm();
  servicePartnerHaptic();
  if (!activeWallAlarm) processWallEvents();
  runStateMachine();
  servicePartnerPages();

  if (currentPageType == "main" && activePartnerPage == 0 &&
      !refreshInProgress &&
      !displayBusyPhase &&
      millis() >= displayQuietUntil &&
      !renderJobQueued &&
      !activeWallAlarm &&
      !wallAlarmDueSoon() &&
      (millis() - lastTimedMainRefresh > timedMainRefreshInterval)) {
    Serial.println("TIMED MAIN FULL REFRESH");
    if (renderOpCount > 0) updateDisplayFromRenderOps();
  }

  delay(1);
}
