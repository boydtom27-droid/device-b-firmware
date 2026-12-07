/*
  ESP32-S3 + Waveshare 2.13-inch monochrome e-Paper HAT V4
  NATIVE PANEL + MATCHING HAT TEST, NOT A 7.5-INCH TEST.

  Library: GxEPD2 by Jean-Marc Zingg + Adafruit GFX
  Display class: GxEPD2_213_B74 (SSD1680 / 122x250 V4-compatible)
  SPI mode: 4-wire (BS = 0)

  Original soldered Pocket Device wiring:
   HAT BUSY -> GPIO7       HAT RST -> GPIO8
   HAT DC   -> GPIO9       HAT CS  -> GPIO10
   HAT DIN  -> GPIO11      HAT CLK -> GPIO12
   HAT VCC  -> 3V3         HAT GND -> GND

  GPIO14 refresh button, haptic GPIO4/2/21 are not used here.
  No Wi-Fi or relay requests. Performs ONE full refresh on startup.
  Do not connect the 7.5-inch panel to the 2.13-inch HAT for this test.
*/

#include <Arduino.h>
#include <SPI.h>
#include <GxEPD2_BW.h>

constexpr int PIN_BUSY = 7;
constexpr int PIN_RST  = 8;
constexpr int PIN_DC   = 9;
constexpr int PIN_CS   = 10;
constexpr int PIN_MOSI = 11;
constexpr int PIN_SCK  = 12;

GxEPD2_BW<GxEPD2_213_B74, GxEPD2_213_B74::HEIGHT> display(
    GxEPD2_213_B74(PIN_CS, PIN_DC, PIN_RST, PIN_BUSY));

void renderTestPage()
{
  const int16_t w = display.width();
  const int16_t h = display.height();
  display.fillScreen(GxEPD_WHITE);
  display.drawRect(1, 1, w - 2, h - 2, GxEPD_BLACK);
  display.fillRect(7, 7, 55, 23, GxEPD_BLACK);
  display.setTextColor(GxEPD_WHITE);
  display.setTextSize(2);
  display.setCursor(12, 11);
  display.print("PASS");
  display.setTextColor(GxEPD_BLACK);
  display.setTextSize(2);
  display.setCursor(70, 11);
  display.print("2.13 V4");
  display.setTextSize(1);
  display.setCursor(10, 46);
  display.print("ESP32-S3   GxEPD2_B74");
  display.setCursor(10, 59);
  display.print("BUSY7 RST8 DC9 CS10");
  display.setCursor(10, 72);
  display.print("DIN11 CLK12");
  // Alternating vertical bars make stuck/shifted pixel data obvious.
  for (int16_t x = 12; x < w - 12; x += 16)
    display.fillRect(x, 94, 8, 12, GxEPD_BLACK);
  display.drawLine(12, h - 12, w - 12, h - 12, GxEPD_BLACK);
}

void setup()
{
  Serial.begin(115200);
  delay(1500);
  Serial.println();
  Serial.println("WD_S3_213_V4_NATIVE_TEST_V1");
  Serial.printf("SPI SCK=%d MOSI=%d CS=%d DC=%d RST=%d BUSY=%d\n",
                PIN_SCK, PIN_MOSI, PIN_CS, PIN_DC, PIN_RST, PIN_BUSY);
  pinMode(PIN_BUSY, INPUT);
  Serial.printf("BUSY before init: %d (not a functional test by itself)\n",
                digitalRead(PIN_BUSY));
  SPI.begin(PIN_SCK, -1, PIN_MOSI, PIN_CS);

  // 2ms reset pulse is used for Waveshare HATs with reset-conditioning circuits.
  // The library's serial diagnostics report display/controller BUSY waits.
  Serial.println("Display init (2 ms RST) ...");
  display.init(115200, true, 2, false);
  display.setRotation(1);    // Landscape, nominal 250x122 visible pixels
  display.setFullWindow();
  Serial.printf("Canvas dimensions: %d x %d\n", display.width(), display.height());

  Serial.println("Full refresh starting ...");
  uint32_t start = millis();
  display.firstPage();
  do {
    renderTestPage();
  } while (display.nextPage());
  uint32_t elapsed = millis() - start;
  Serial.printf("Full refresh sequence returned after %lu ms\n",
                static_cast<unsigned long>(elapsed));
  display.hibernate();
  Serial.printf("Hibernate complete. BUSY currently %d\n", digitalRead(PIN_BUSY));
  Serial.println("One-shot test complete. Reset the ESP to repeat.");
}

void loop()
{
  delay(1000);
}
