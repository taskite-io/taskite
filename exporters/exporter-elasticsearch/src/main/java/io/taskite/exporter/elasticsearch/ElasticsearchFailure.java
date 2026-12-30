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
package io.taskite.exporter.elasticsearch;

import java.util.Locale;

final class ElasticsearchFailure extends IllegalStateException {
  enum Reason {
    TIMEOUT,
    IO,
    AUTHENTICATION,
    THROTTLED,
    SERVER,
    MAPPING,
    RESPONSE,
    OTHER;

    String tag() {
      return name().toLowerCase(Locale.ROOT);
    }
  }

  private final Reason reason;

  ElasticsearchFailure(Reason reason, String message, Throwable cause) {
    super(message, cause);
    this.reason = reason;
  }

  ElasticsearchFailure(Reason reason, String message) {
    this(reason, message, null);
  }

  Reason reason() {
    return reason;
  }

  static Reason status(int status) {
    return status(status, "");
  }

  static Reason status(int status, String type) {
    if (status == 401 || status == 403) {
      return Reason.AUTHENTICATION;
    }
    if (status == 429) {
      return Reason.THROTTLED;
    }
    if (status >= 500 && status <= 599) {
      return Reason.SERVER;
    }
    if (status == 400
        && (type.equals("mapper_parsing_exception")
            || type.equals("strict_dynamic_mapping_exception")
            || type.equals("document_parsing_exception"))) {
      return Reason.MAPPING;
    }
    return Reason.OTHER;
  }

  static String excerpt(String value) {
    return value.length() > 512 ? value.substring(0, 512) + "..." : value;
  }
}
