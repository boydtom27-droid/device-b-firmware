/*
  WD ESP32-S3 PASSIVE GPIO DIAGNOSTIC V1

  Tests suspected shorts on the former Pocket Device / Wall Device display wires.
  This firmware NEVER drives the probed GPIOs as outputs, NEVER issues SPI
  transactions, and NEVER attempts to power or refresh the e-paper panel.

  For the most interpretable results:
    1. Power off the ESP32-S3 completely.
    2. Disconnect the eight-wire plug from the e-paper HAT/driver board.
       Keep the wiring soldered to the ESP32 if that is where a short is suspected.
    3. Reconnect USB power and open the serial monitor at 115200 baud.
    4. Keep the GPIO14 refresh button released during the test.

  The diagnostics use ONLY weak internal pulls (~tens of kohms). Results are
  indicative, not a reliable confirmation of solder shorts. Confirm suspected
  pairs with a multimeter in resistance/continuity mode with power REMOVED.

  GPIOs 7-12 are WD display pins; GPIO13/14 are nearby ESP32-S3 pads.
  GPIO14 also has a button attached; pressed would legitimately read LOW.
*/

#include <Arduino.h>

constexpr uint8_t kPins[] = {7, 8, 9, 10, 11, 12, 13, 14};
constexpr size_t kCount = sizeof(kPins) / sizeof(kPins[0]);

void neutralise() {
  for (size_t i = 0; i < kCount; ++i) pinMode(kPins[i], INPUT);
  delay(15);
}

uint8_t stableRead(uint8_t p) {
  int high = 0;
  for (int i = 0; i < 15; ++i) {
    high += (digitalRead(p) == HIGH);
    delay(1);
  }
  return (high >= 8) ? 1 : 0;
}

void singlePinTest() {
  Serial.println("\nSINGLE-PIN WEAK PULL TEST (UP / DOWN):");
  Serial.println("  UP=1 DOWN=0 means weak pulls can control the input;");
  Serial.println("  UP=0 DOWN=0 suggests a low bias (not necessarily a short);");
  Serial.println("  UP=1 DOWN=1 suggests a high bias (not necessarily a short).");
  for (size_t i = 0; i < kCount; ++i) {
    const uint8_t p = kPins[i];
    neutralise();
    pinMode(p, INPUT_PULLUP);
    delay(20);
    const uint8_t u = stableRead(p);
    neutralise();
    pinMode(p, INPUT_PULLDOWN);
    delay(20);
    const uint8_t d = stableRead(p);
    Serial.printf("  GPIO%02u: UP=%u  DOWN=%u", (unsigned)p, (unsigned)u, (unsigned)d);
    if (u == 1 && d == 0) Serial.print("  [follows weak pull]");
    else if (u == 0 && d == 0) Serial.print("  [held LOW / load]");
    else if (u == 1 && d == 1) Serial.print("  [held HIGH / load]");
    else Serial.print("  [unstable/indeterminate]");
    Serial.println();
  }
  neutralise();
}

void pairPinTest() {
  Serial.println("\nPAIR TEST (one weak pull UP, the other weak pull DOWN):");
  Serial.println("  Shorted/coupled pins may read alike even with opposing weak pulls.");
  Serial.println("  A SUSPECT result is NOT proof; absence is NOT proof of isolation.");
  for (size_t i = 0; i < kCount; ++i) {
    for (size_t j = i + 1; j < kCount; ++j) {
      const uint8_t a = kPins[i];
      const uint8_t b = kPins[j];
      neutralise();
      pinMode(a, INPUT_PULLUP);
      pinMode(b, INPUT_PULLDOWN);
      delay(25);
      const uint8_t a1 = stableRead(a);
      const uint8_t b1 = stableRead(b);
      neutralise();
      pinMode(a, INPUT_PULLDOWN);
      pinMode(b, INPUT_PULLUP);
      delay(25);
      const uint8_t a2 = stableRead(a);
      const uint8_t b2 = stableRead(b);

      const bool expected = (a1 == 1 && b1 == 0 && a2 == 0 && b2 == 1);
      const bool sameBoth = (a1 == b1 && a2 == b2);
      if (!expected) {
        Serial.printf("  %u-%u: Aup/Bdown=%u/%u, Adown/Bup=%u/%u => %s\n",
                      (unsigned)a, (unsigned)b,
                      (unsigned)a1, (unsigned)b1, (unsigned)a2, (unsigned)b2,
                      sameBoth ? "SUSPECT coupling; check with meter" : "INDETERMINATE");
      }
    }
  }
  neutralise();
  Serial.println("  Unlisted pairs behaved independently under weak pulls.");
}

void setup() {
  Serial.begin(115200);
  delay(1500);
  Serial.println("\nWD_S3_PASSIVE_GPIO_DIAGNOSTIC_V1");
  Serial.println("NO SPI / NO DISPLAY COMMANDS / NO GPIO OUTPUTS");
  Serial.println("HAT should be disconnected at eight-wire plug for reliable isolation tests.");
  neutralise();
}

void loop() {
  singlePinTest();
  pairPinTest();
  Serial.println("\nCycle complete. Next measurement in 15 seconds.");
  delay(15000);
}
