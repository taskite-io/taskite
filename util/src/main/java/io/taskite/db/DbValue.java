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
package io.taskite.db;

import io.taskite.util.BufferReader;
import io.taskite.util.BufferWriter;

/**
 * Binary value stored in a typed column family. This shared contract has no database dependency, so
 * protocol records can be persisted directly using their existing buffer encoding.
 */
public interface DbValue extends BufferWriter, BufferReader {}
