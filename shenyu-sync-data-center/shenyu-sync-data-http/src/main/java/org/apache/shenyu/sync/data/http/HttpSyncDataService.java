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

package org.apache.shenyu.sync.data.http;

import com.google.common.base.Splitter;
import com.google.common.collect.Lists;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import okhttp3.Headers;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okhttp3.ResponseBody;
import org.apache.commons.lang3.StringUtils;
import org.apache.shenyu.common.concurrent.ShenyuThreadFactory;
import org.apache.shenyu.common.config.ShenyuConfig;
import org.apache.shenyu.common.constant.Constants;
import org.apache.shenyu.common.constant.InstanceTypeConstants;
import org.apache.shenyu.common.dto.ConfigData;
import org.apache.shenyu.common.enums.ConfigGroupEnum;
import org.apache.shenyu.common.exception.ShenyuException;
import org.apache.shenyu.common.utils.BoundServerPort;
import org.apache.shenyu.common.utils.GsonUtils;
import org.apache.shenyu.common.utils.SystemInfoUtils;
import org.apache.shenyu.common.utils.ThreadUtils;
import org.apache.shenyu.sync.data.api.AuthDataSubscriber;
import org.apache.shenyu.sync.data.api.DiscoveryUpstreamDataSubscriber;
import org.apache.shenyu.sync.data.api.MetaDataSubscriber;
import org.apache.shenyu.sync.data.api.PluginDataSubscriber;
import org.apache.shenyu.sync.data.api.ProxySelectorDataSubscriber;
import org.apache.shenyu.sync.data.api.AiProxyApiKeyDataSubscriber;
import org.apache.shenyu.sync.data.api.SyncDataService;
import org.apache.shenyu.sync.data.http.config.HttpConfig;
import org.apache.shenyu.sync.data.http.refresh.DataRefreshFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.web.context.WebServerInitializedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.util.Assert;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.web.util.UriComponentsBuilder;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * HTTP long polling implementation.
 */
public class HttpSyncDataService implements SyncDataService {

    /**
     * logger.
     */
    private static final Logger LOG = LoggerFactory.getLogger(HttpSyncDataService.class);

    private static final AtomicBoolean RUNNING = new AtomicBoolean(false);

    private static final String JSON_DATA_KEY = "data";

    private static final String JSON_MD5_KEY = "md5";

    private static final String JSON_LAST_MODIFY_TIME_KEY = "lastModifyTime";

    private ExecutorService executor;

    private final List<String> serverList;

    private final DataRefreshFactory factory;

    private final AccessTokenManager accessTokenManager;

    private final OkHttpClient okHttpClient;

    private final ShenyuConfig shenyuConfig;

    private final boolean compactDiscoveryPayload;

    private final ConcurrentMap<String, Boolean> serverCompactDiscovery = new ConcurrentHashMap<>();

    private final ConcurrentMap<Boolean, DiscoveryStamp> discoveryPollStamps = new ConcurrentHashMap<>();

    /**
     * Port of the application listener. Zero until the server initialization event.
     */
    private volatile int boundPort;

    public HttpSyncDataService(final HttpConfig httpConfig,
                               final PluginDataSubscriber pluginDataSubscriber,
                               final OkHttpClient okHttpClient,
                               final List<MetaDataSubscriber> metaDataSubscribers,
                               final List<AuthDataSubscriber> authDataSubscribers,
                               final List<ProxySelectorDataSubscriber> proxySelectorDataSubscribers,
                               final List<DiscoveryUpstreamDataSubscriber> discoveryUpstreamDataSubscribers,
                               final List<AiProxyApiKeyDataSubscriber> aiProxyApiKeyDataSubscribers,
                               final AccessTokenManager accessTokenManager,
                               final ShenyuConfig shenyuConfig) {
        this.accessTokenManager = accessTokenManager;
        this.factory = new DataRefreshFactory(
                pluginDataSubscriber,
                metaDataSubscribers,
                authDataSubscribers,
                proxySelectorDataSubscribers,
                discoveryUpstreamDataSubscribers,
                aiProxyApiKeyDataSubscribers,
                shenyuConfig.getNamespace()
        );
        this.serverList = Lists.newArrayList(Splitter.on(",").split(httpConfig.getUrl()));
        this.okHttpClient = okHttpClient;
        this.shenyuConfig = shenyuConfig;
        this.compactDiscoveryPayload = httpConfig.isCompactDiscoveryPayload();
        this.start();
    }

    /**
     * Record the application listener port. The management server and any port that is not yet bound
     * are ignored, so long polling does not publish a placeholder.
     *
     * @param event web server initialization event
     */
    @EventListener
    public void onWebServerInitialized(final WebServerInitializedEvent event) {
        if (Objects.isNull(event.getWebServer()) || Objects.isNull(event.getApplicationContext())) {
            return;
        }
        OptionalInt resolved = BoundServerPort.resolve(event.getApplicationContext().getServerNamespace(), event.getWebServer().getPort());
        if (resolved.isEmpty()) {
            LOG.debug("Ignore http sync port from namespace {} port {}", event.getApplicationContext().getServerNamespace(), event.getWebServer().getPort());
            return;
        }
        int observed = resolved.getAsInt();
        if (boundPort == observed) {
            return;
        }
        boundPort = observed;
        LOG.info("Application server bound on port {}, http sync will report it", observed);
    }

    private void start() {
        // It could be initialized multiple times, so you need to control that.
        if (RUNNING.compareAndSet(false, true)) {
            // fetch all group configs.
            this.fetchGroupConfig(ConfigGroupEnum.values());
            int threadSize = serverList.size();
            this.executor = new ThreadPoolExecutor(threadSize, threadSize, 60L, TimeUnit.SECONDS,
                    new LinkedBlockingQueue<>(),
                    ShenyuThreadFactory.create("http-long-polling", true));
            // start long polling, each server creates a thread to listen for changes.
            this.serverList.forEach(server -> this.executor.execute(new HttpLongPollingTask(server)));
        } else {
            LOG.info("shenyu http long polling was started, executor=[{}]", executor);
        }
    }

    private void fetchGroupConfig(final ConfigGroupEnum... groups) throws ShenyuException {
        for (int index = 0; index < this.serverList.size(); index++) {
            String server = serverList.get(index);
            try {
                this.doFetchGroupConfig(server, groups);
                break;
            } catch (ShenyuException e) {
                // no available server, throw exception.
                if (index >= serverList.size() - 1) {
                    throw e;
                }
                LOG.warn("fetch config fail, try another one: {}", serverList.get(index + 1));
            }
        }
    }

    private void doFetchGroupConfig(final String server, final ConfigGroupEnum... groups) {
        StringBuilder params = new StringBuilder();
        for (ConfigGroupEnum groupKey : groups) {
            params.append("groupKeys").append("=").append(groupKey.name()).append("&");
        }
        params.append("namespaceId").append("=").append(shenyuConfig.getNamespace());
        String url = server + Constants.SHENYU_ADMIN_PATH_CONFIGS_FETCH + "?" + StringUtils.removeEnd(params.toString(), "&");
        LOG.info("request configs: [{}]", url);
        String json;
        boolean servedCompact = false;
        Request.Builder requestBuilder = new Request.Builder().url(url)
                .addHeader(Constants.X_ACCESS_TOKEN, this.accessTokenManager.getAccessToken())
                .get();
        if (this.compactDiscoveryPayload) {
            requestBuilder.addHeader(Constants.X_SHENYU_DISCOVERY_PAYLOAD, Constants.COMPACT_DISCOVERY_PAYLOAD_V1);
        }
        Request request = requestBuilder.build();
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                String message = String.format("fetch config fail from server[%s], http status code[%s]", url, response.code());
                LOG.warn(message);
                throw new ShenyuException(message);
            }
            servedCompact = this.compactDiscoveryPayload
                    && Constants.COMPACT_DISCOVERY_PAYLOAD_V1.equals(response.header(Constants.X_SHENYU_DISCOVERY_PAYLOAD));
            ResponseBody responseBody = response.body();
            Assert.notNull(responseBody, "Resolve response responseBody failed.");
            json = responseBody.string();
        } catch (IOException e) {
            String message = String.format("fetch config fail from server[%s], %s", url, e.getMessage());
            LOG.warn(message);
            throw new ShenyuException(message, e);
        }
        // Commit polling stamps only after cache/subscriber refresh succeeds so partial fetch failures
        // never acknowledge unapplied Discovery configurations.
        boolean updated = this.updateCacheWithJson(json);
        boolean representationSwitched = recordFetchedDiscoveryStamp(server, json, servedCompact);
        if (updated || representationSwitched) {
            LOG.debug("get latest configs: [{}]", json);
            return;
        }
        // not updated. it is likely that the current config server has not been updated yet. wait a moment.
        LOG.info("The config of the server[{}] has not been updated or is out of date. Wait for listening for changes again.", server);
        ThreadUtils.sleep(TimeUnit.SECONDS, 5);
    }

    private boolean recordFetchedDiscoveryStamp(final String server, final String json, final boolean servedCompact) {
        if (!this.compactDiscoveryPayload) {
            return false;
        }
        JsonObject root = GsonUtils.getGson().fromJson(json, JsonObject.class);
        if (Objects.isNull(root) || !root.has(JSON_DATA_KEY) || !root.get(JSON_DATA_KEY).isJsonObject()) {
            return false;
        }
        JsonElement discoveryNode = root.getAsJsonObject(JSON_DATA_KEY).get(ConfigGroupEnum.DISCOVER_UPSTREAM.name());
        if (Objects.isNull(discoveryNode) || !discoveryNode.isJsonObject()) {
            return false;
        }
        JsonObject discoveryObj = discoveryNode.getAsJsonObject();
        if (!discoveryObj.has(JSON_MD5_KEY) || !discoveryObj.has(JSON_LAST_MODIFY_TIME_KEY)) {
            return false;
        }
        DiscoveryStamp fetchedStamp = new DiscoveryStamp(
                discoveryObj.get(JSON_MD5_KEY).getAsString(), discoveryObj.get(JSON_LAST_MODIFY_TIME_KEY).getAsLong());
        DiscoveryStamp previousStamp = discoveryPollStamps.get(servedCompact);
        DiscoveryStamp updatedStamp = discoveryPollStamps.merge(servedCompact, fetchedStamp, HttpSyncDataService::preferFresherStamp);
        boolean stampAdvanced = !Objects.equals(updatedStamp, previousStamp) && discoveryPollStamps.containsKey(!servedCompact);
        Boolean previousServer = serverCompactDiscovery.put(server, servedCompact);
        boolean serverSwitched = Objects.isNull(previousServer)
                ? discoveryPollStamps.containsKey(!servedCompact)
                : previousServer.booleanValue() != servedCompact;
        return serverSwitched || stampAdvanced;
    }

    private static DiscoveryStamp preferFresherStamp(final DiscoveryStamp existing, final DiscoveryStamp incoming) {
        if (incoming.lastModifyTime() > existing.lastModifyTime()) {
            return incoming;
        }
        if (incoming.lastModifyTime() == existing.lastModifyTime() && !Objects.equals(incoming.md5(), existing.md5())) {
            return incoming;
        }
        return existing;
    }


    /**
     * update local cache.
     *
     * @param json the response from config server.
     * @return true: the local cache was updated. false: not updated.
     */
    private boolean updateCacheWithJson(final String json) {
        JsonObject jsonObject = GsonUtils.getGson().fromJson(json, JsonObject.class);
        // if the config cache will be updated?
        return factory.executor(jsonObject.getAsJsonObject(JSON_DATA_KEY));
    }

    private void doLongPolling(final String server) {
        MultiValueMap<String, String> params = new LinkedMultiValueMap<>(8);
        for (ConfigGroupEnum group : ConfigGroupEnum.values()) {
            String value = resolveLongPollGroupValue(server, group, factory.cacheConfigData(group));
            if (Objects.nonNull(value)) {
                params.put(group.name(), Lists.newArrayList(value));
            }
        }
        params.put("namespaceId", Lists.newArrayList(shenyuConfig.getNamespace()));
        LOG.debug("listener params: [{}]", params);
        Headers.Builder headerBuilder = new Headers.Builder()
                .add(Constants.X_ACCESS_TOKEN, this.accessTokenManager.getAccessToken())
                .add("Content-Type", "application/x-www-form-urlencoded")
                .add(InstanceTypeConstants.BOOTSTRAP_INSTANCE_INFO, SystemInfoUtils.getSystemInfo());
        if (this.compactDiscoveryPayload) {
            headerBuilder.add(Constants.X_SHENYU_DISCOVERY_PAYLOAD, Constants.COMPACT_DISCOVERY_PAYLOAD_V1);
        }
        int port = boundPort;
        if (port > 0) {
            headerBuilder.add("X-Real-PORT", String.valueOf(port));
        }
        Headers headers = headerBuilder.build();
        String listenerUrl = server + Constants.SHENYU_ADMIN_PATH_CONFIGS_LISTENER;
        String uri = UriComponentsBuilder.fromHttpUrl(listenerUrl).queryParams(params).build(true).toUriString();
        Request request = new Request.Builder()
                .url(uri)
                .headers(headers)
                .post(RequestBody.create("", null))
                .build();

        JsonArray groupJson;
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                String message = String.format("listener configs fail, server:[%s], http status code[%s]", server, response.code());
                throw new ShenyuException(message);
            }
            ResponseBody responseBody = response.body();
            Assert.notNull(responseBody, "Resolve response body failed.");
            String json = responseBody.string();
            LOG.info("listener result: [{}]", json);
            JsonElement responseFromServer = GsonUtils.getGson().fromJson(json, JsonElement.class);
            if (Objects.isNull(responseFromServer) || responseFromServer.isJsonNull()) {
                return;
            }
            JsonElement element = responseFromServer.getAsJsonObject().get(JSON_DATA_KEY);
            if (Objects.isNull(element) || element.isJsonNull()) {
                return;
            }
            groupJson = element.getAsJsonArray();
        } catch (IOException e) {
            String message = String.format("listener configs fail, server:[%s], %s", server, e.getMessage());
            throw new ShenyuException(message, e);
        }

        if (Objects.nonNull(groupJson) && !groupJson.isEmpty()) {
            // fetch group configuration async.
            ConfigGroupEnum[] changedGroups = GsonUtils.getGson().fromJson(groupJson, ConfigGroupEnum[].class);
            LOG.info("Group config changed: {}", Arrays.toString(changedGroups));
            this.doFetchGroupConfig(server, changedGroups);
        }
    }

    private String resolveLongPollGroupValue(final String server, final ConfigGroupEnum group, final ConfigData<?> cacheConfig) {
        if (group == ConfigGroupEnum.DISCOVER_UPSTREAM && this.compactDiscoveryPayload) {
            Boolean serverCompact = serverCompactDiscovery.get(server);
            DiscoveryStamp stamp = Objects.nonNull(serverCompact) ? discoveryPollStamps.get(serverCompact) : null;
            if (Objects.nonNull(stamp)) {
                return String.join(",", stamp.md5(), String.valueOf(stamp.lastModifyTime()));
            }
        }
        return Objects.isNull(cacheConfig) ? null
                : String.join(",", cacheConfig.getMd5(), String.valueOf(cacheConfig.getLastModifyTime()));
    }

    @Override
    public void close() {
        RUNNING.set(false);
        if (Objects.nonNull(executor)) {
            executor.shutdownNow();
            // help gc
            executor = null;
        }
    }

    class HttpLongPollingTask implements Runnable {

        private final String server;

        HttpLongPollingTask(final String server) {
            this.server = server;
        }

        @Override
        public void run() {
            while (RUNNING.get()) {
                int retryTimes = 10;
                for (int time = 1; time <= retryTimes; time++) {
                    try {
                        //do long polling.
                        doLongPolling(server);
                        break;
                    } catch (Exception e) {
                        // print warnning LOG.
                        if (time < retryTimes) {
                            LOG.warn("Long polling failed, tried {} times, {} times left, will be suspended for a while! {}",
                                    time, retryTimes - time, e.getMessage());
                            ThreadUtils.sleep(TimeUnit.SECONDS, 5);
                            continue;
                        }
                        // print error, then suspended for a while.
                        LOG.error("Long polling failed, try again after 5 minutes!", e);
                        ThreadUtils.sleep(TimeUnit.MINUTES, 5);
                    }
                }
            }
            LOG.warn("Stop http long polling.");
        }
    }

    private record DiscoveryStamp(String md5, long lastModifyTime) {
    }
}
