/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.shenyu.admin.listener;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Data cache to compare if data has changed.
 *
 * @since 2.0.0
 */
public class ConfigDataCache {
    
    private final String group;

    private volatile String md5;

    private final String json;

    private volatile long lastModifyTime;

    private final String namespaceId;

    // Internal publication order. Accessed while computing this cache key.
    private long rebuildOrder;

    private final List<?> data;
    
    /**
     * Instantiates a new Config data cache.
     *
     * @param group          the group
     * @param json           the json
     * @param md5            the md5
     * @param lastModifyTime the last modify time
     * @param namespaceId    the namespaceId
     */
    public ConfigDataCache(final String group, final String json, final String md5, final long lastModifyTime, final String namespaceId) {
        this(group, namespaceId, new CachedPayload(json, md5, null), lastModifyTime);
    }

    private ConfigDataCache(final String group, final String namespaceId, final CachedPayload payload, final long lastModifyTime) {
        this.group = group;
        this.namespaceId = namespaceId;
        this.json = payload.json();
        this.md5 = payload.md5();
        this.lastModifyTime = lastModifyTime;
        this.data = Objects.isNull(payload.data()) ? null : Collections.unmodifiableList(new ArrayList<>(payload.data()));
    }

    /**
     * Create a cache snapshot carrying immutable typed items without retaining duplicate JSON text.
     *
     * @param group          the cache key
     * @param namespaceId    the namespaceId
     * @param md5            the json md5
     * @param lastModifyTime publication timestamp
     * @param data           the typed snapshot items
     * @return new cache snapshot
     */
    public static ConfigDataCache create(final String group, final String namespaceId,
                                         final String md5, final long lastModifyTime, final List<?> data) {
        return new ConfigDataCache(group, namespaceId, new CachedPayload(null, md5, data), lastModifyTime);
    }
    
    /**
     * Update.
     *
     * @param md5            the md 5
     * @param lastModifyTime the last modify time
     */
    protected synchronized void update(final String md5, final long lastModifyTime) {
        this.md5 = md5;
        this.lastModifyTime = lastModifyTime;
    }
    
    /**
     * Gets group.
     *
     * @return the group
     */
    public String getGroup() {
        return group;
    }
    
    /**
     * Gets md5.
     *
     * @return the md5
     */
    public String getMd5() {
        return md5;
    }
    
    /**
     * Gets last modify time.
     *
     * @return the last modify time
     */
    public long getLastModifyTime() {
        return lastModifyTime;
    }
    
    /**
     * Gets json.
     *
     * @return the json
     */
    public String getJson() {
        return json;
    }

    /**
     * Gets namespaceId.
     *
     * @return the namespaceId
     */
    public String getNamespaceId() {
        return namespaceId;
    }

    long getRebuildOrder() {
        return rebuildOrder;
    }

    void setRebuildOrder(final long rebuildOrder) {
        this.rebuildOrder = rebuildOrder;
    }

    /**
     * Gets cached typed snapshot items when available.
     *
     * @return immutable snapshot items, or {@code null} when only JSON was supplied
     */
    public List<?> getData() {
        return data;
    }

    @Override
    public String toString() {
        return "{"
                + "group='" + group + '\''
                + ", md5='" + md5 + '\''
                + ", lastModifyTime=" + lastModifyTime
                + '}';
    }

    private record CachedPayload(String json, String md5, List<?> data) {
    }
}
