package io.fginc.legio.console;

import java.math.BigDecimal;
import java.time.LocalDate;

/**
 * An order of the demo map {@value ComputeCommands#ORDERS}, written by {@code fill}.
 *
 * @param id key of the order in the map, {@code ORD-000001} and up
 * @param customer a person or a business
 * @param city delivery city
 * @param amount in euros, two decimals
 * @param date order date
 */
record Order(String id, String customer, String city, BigDecimal amount, LocalDate date) {}
