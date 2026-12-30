/*
 * Copyright (c) 2026 lzgabel and Taskite contributors
 *
 * Licensed under the Taskite Community License, Version 1.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at:
 *
 *     https://github.com/taskite-io/taskite/blob/main/LICENSE
 *
 * The Software is source-available for non-commercial use and limited evaluation
 * use. Other commercial use requires a separate written license. The Software is
 * provided "AS IS", without warranties or conditions of any kind.
 */
package io.taskite.protocol.record.intent.broker;

import io.taskite.protocol.record.intent.Intent;

public enum ExporterPositionIntent implements Intent {
  UPDATE((short) 0),
  UPDATED((short) 1);
  private final short value;

  ExporterPositionIntent(short value) {
    this.value = value;
  }

  @Override
  public short value() {
    return value;
  }

  @Override
  public boolean isEvent() {
    return this == UPDATED;
  }

  public static Intent from(short value) {
    return switch (value) {
      case 0 -> UPDATE;
      case 1 -> UPDATED;
      default -> Intent.UNKNOWN;
    };
  }
}
