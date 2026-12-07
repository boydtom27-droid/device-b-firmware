/*
  ESP32-S3 wall display-only diagnostic (NO Wi-Fi, relay or haptics).
  Only run with a verified electrically compatible 7.5-inch tri-colour driver HAT.
  Do not attach the 7.5-inch raw panel to the 2.13-inch HAT until compatibility
  of the FPC connections and panel driving circuitry has been established.

  Wiring from salvaged PD ESP32-S3 board:
    BUSY=7, RST=8, DC=9, CS=10, DIN/MOSI=11, CLK/SCK=12.
    GPIO14 button not needed. GPIO4/2/21 haptics untouched.
  This test assumes the HAT requires NO separate PWR enable signal.
  If the 7.5-inch HAT needs a dedicated PWR pin, connect/configure that
  separately, not through an existing haptic output.
*/
#include <SPI.h>
#include <GxEPD2_3C.h>

constexpr int PIN_BUSY = 7;
constexpr int PIN_RST  = 8;
constexpr int PIN_DC   = 9;
constexpr int PIN_CS   = 10;
constexpr int PIN_MOSI = 11;
constexpr int PIN_SCK  = 12;

GxEPD2_3C<GxEPD2_750c_Z08, GxEPD2_750c_Z08::HEIGHT> display(
    GxEPD2_750c_Z08(PIN_CS, PIN_DC, PIN_RST, PIN_BUSY));

void setup() {
  Serial.begin(115200);
  delay(1500);
  Serial.println("\nWD_S3_DISPLAY_ONLY_TEST_V1");
  Serial.printf("SPI SCK=%d MOSI=%d CS=%d DC=%d RST=%d BUSY=%d\n",
                PIN_SCK, PIN_MOSI, PIN_CS, PIN_DC, PIN_RST, PIN_BUSY);
  pinMode(PIN_BUSY, INPUT);
  Serial.printf("BUSY before init=%d\n", digitalRead(PIN_BUSY));
  SPI.begin(PIN_SCK, -1, PIN_MOSI, PIN_CS);

  Serial.println("DISPLAY INIT (short 2 ms reset)");
  display.init(115200, true, 2, false);
  display.setRotation(0);
  display.setFullWindow();

  Serial.println("DISPLAY FIRSTPAGE");
  display.firstPage();
  do {
    display.fillScreen(GxEPD_WHITE);
    display.drawRect(2, 2, 796, 476, GxEPD_BLACK);
    display.fillRect(20, 20, 350, 95, GxEPD_BLACK);
    display.fillRect(390, 20, 380, 95, GxEPD_RED);
    display.setTextColor(GxEPD_BLACK);
    display.setTextSize(4);
    display.setCursor(30, 205);
    display.print("WD DISPLAY TEST");
    display.setTextSize(3);
    display.setCursor(30, 270);
    display.print("S3: 7 8 9 10 11 12");
    display.setCursor(30, 335);
    display.print("Relay not required");
  } while (display.nextPage());
  Serial.println("DISPLAY NEXT_PAGE COMPLETE");
  display.hibernate();
  Serial.println("DISPLAY HIBERNATE COMPLETE");
}

void loop() { delay(1000); }
