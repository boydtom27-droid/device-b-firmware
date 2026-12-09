/*
  WD / ESP32-S3 standalone Waveshare 7.5-inch BLACK/WHITE/RED display test.
  No Wi-Fi, relay, HTTP requests, alarms, or haptic outputs.

  IMPORTANT:
    This sketch DOES NOT establish electrical compatibility of a donor HAT.
    Only run after the 7.5-inch panel's FPC power-rail connections and
    driver power circuitry have been verified against the panel datasheet.
    An incompatible donor HAT can damage the panel despite correct code.

  Pins: inherited from the successfully tested Pocket Device wiring
    BUSY GPIO7       RST GPIO8       DC GPIO9        CS GPIO10
    MOSI GPIO11      SCK GPIO12      3V3 -> HAT VCC  GND -> HAT GND

  Waveshare HAT 4-wire SPI: BS=0.
  Driver: GxEPD2_750c_Z08 (same as existing WD firmware).
  Optional external HAT PWR/EN not driven here; donor 2.13 HAT has no PWR pin.

  One refresh on each ESP reset, then hibernate. No automatic re-refresh.
  Serial at 115200. ESP32-S3 USB CDC On Boot should be enabled for USB logging.

  Arduino dependencies:
    GxEPD2 by Jean-Marc Zingg
    Adafruit GFX Library
*/

#include <Arduino.h>
#include <SPI.h>
#include <GxEPD2_3C.h>

static constexpr int EPD_BUSY = 7;
static constexpr int EPD_RST  = 8;
static constexpr int EPD_DC   = 9;
static constexpr int EPD_CS   = 10;
static constexpr int EPD_MOSI = 11;
static constexpr int EPD_SCK  = 12;

// Full-height buffer: ESP32-S3 with PSRAM, as used by existing WD sketch.
GxEPD2_3C<GxEPD2_750c_Z08, GxEPD2_750c_Z08::HEIGHT> display(
  GxEPD2_750c_Z08(EPD_CS, EPD_DC, EPD_RST, EPD_BUSY));

static void drawTestPattern() {
  const int16_t w = display.width();
  const int16_t h = display.height();

  display.fillScreen(GxEPD_WHITE);
  display.drawRect(3, 3, w - 6, h - 6, GxEPD_BLACK);

  // Large blocks make black, white, and red operation easy to distinguish.
  display.fillRect(20, 22, w / 2 - 30, 96, GxEPD_BLACK);
  display.fillRect(w / 2 + 10, 22, w / 2 - 30, 96, GxEPD_RED);
  display.drawRect(20, 22, w / 2 - 30, 96, GxEPD_BLACK);
  display.drawRect(w / 2 + 10, 22, w / 2 - 30, 96, GxEPD_BLACK);

  display.setTextColor(GxEPD_BLACK);
  display.setTextSize(4);
  display.setCursor(28, 190);
  display.print("7.5 INCH B TEST");
  display.setTextSize(2);
  display.setCursor(28, 253);
  display.print("ESP32-S3  /  OFFLINE");
  display.setCursor(28, 288);
  display.print("CLK12 DIN11 CS10 DC9 RST8 BUSY7");
  display.setCursor(28, 323);
  display.print("BLACK / RED / WHITE");

  // 1-pixel lines expose missing columns or unexpected offsets.
  for (int x = 28; x < w - 28; x += 36) {
    display.drawLine(x, 385, x, 432, (x / 36) % 2 == 0 ? GxEPD_BLACK : GxEPD_RED);
  }
  display.drawLine(22, 447, w - 22, 447, GxEPD_BLACK);
}

void setup() {
  Serial.begin(115200);
  delay(1700); // allow Android USB serial monitor to attach
  Serial.println();
  Serial.println("WD_S3_7IN5B_STANDALONE_TEST_V2");
  Serial.println("OFFLINE: no network, no relay, no alarms, one refresh only");
  Serial.printf("GPIO: SCK=%d MOSI=%d CS=%d DC=%d RST=%d BUSY=%d\n",
                EPD_SCK, EPD_MOSI, EPD_CS, EPD_DC, EPD_RST, EPD_BUSY);

  // Leave unrelated GPIOs (GPIO14 button and GPIO4/2/21 haptics) untouched.
  pinMode(EPD_BUSY, INPUT); // no imposed internal pull-up/down
  Serial.printf("BUSY before init: %d (not proof of panel communication)\n",
                digitalRead(EPD_BUSY));

  SPI.begin(EPD_SCK, -1, EPD_MOSI, EPD_CS); // no MISO used
  Serial.println("SPI initialised; display init next");

  // Short reset pulse for HATs with on-board reset conditioning.
  display.init(115200, true, 2, false);
  display.setRotation(0); // 800 x 480 landscape
  display.setFullWindow();
  Serial.printf("Canvas: %d x %d\n", display.width(), display.height());
  Serial.println("Full black/red/white refresh START");
  Serial.flush();

  const uint32_t started_ms = millis();
  display.firstPage();
  do {
    drawTestPattern();
  } while (display.nextPage());
  const uint32_t elapsed_ms = millis() - started_ms;
  Serial.printf("Full refresh API returned after %lu ms\n",
                static_cast<unsigned long>(elapsed_ms));
  Serial.printf("BUSY after refresh: %d\n", digitalRead(EPD_BUSY));

  if (elapsed_ms < 1000) {
    Serial.println("WARNING: implausibly fast 7.5-inch refresh; controller/power/BUSY may be inactive.");
  }
  // The API may also return after a BUSY timeout without physical refresh.
  Serial.println("Check actual panel for black/red/white image; logs alone are not proof.");

  display.hibernate();
  Serial.printf("Hibernate complete; BUSY=%d\n", digitalRead(EPD_BUSY));
  Serial.println("DONE. No more display commands until reset.");
}

void loop() {
  delay(2000);
}
