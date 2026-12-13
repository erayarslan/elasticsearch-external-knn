/*
 * Copyright 2026 Eray Arslan and contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.elasticsearch.plugin.externalknn;

import org.elasticsearch.entitlement.runtime.policy.Policy;
import org.elasticsearch.entitlement.runtime.policy.PolicyParser;
import org.elasticsearch.entitlement.runtime.policy.Scope;
import org.elasticsearch.entitlement.runtime.policy.entitlements.Entitlement;
import org.elasticsearch.entitlement.runtime.policy.entitlements.OutboundNetworkEntitlement;
import org.elasticsearch.test.ESTestCase;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;

public class ExternalKnnEntitlementPolicyTests extends ESTestCase {

    public void testEntitlementPolicyParsesCleanlyAsExternalPlugin() throws Exception {
        Path policyPath = Path.of("src/main/plugin-metadata/entitlement-policy.yaml");
        if (Files.exists(policyPath) == false) {
            policyPath = Path.of("plugin/src/main/plugin-metadata/entitlement-policy.yaml");
        }
        assertTrue("entitlement-policy.yaml must exist at " + policyPath.toAbsolutePath(), Files.isRegularFile(policyPath));
        try (InputStream in = Files.newInputStream(policyPath)) {
            // isExternalPlugin = true enforces ES 9.2.1's esModulesOnly restrictions on external plugins.
            PolicyParser parser = new PolicyParser(in, "external-knn", true);
            Policy policy = parser.parsePolicy();
            assertThat(policy, notNullValue());
            assertThat(policy.name(), equalTo("external-knn"));

            List<Scope> scopes = policy.scopes();
            assertThat(scopes, hasSize(1));
            Scope scope = scopes.get(0);
            assertThat(scope.moduleName(), equalTo("ALL-UNNAMED"));

            List<Entitlement> entitlements = scope.entitlements();
            assertThat(entitlements, hasSize(1));
            assertThat(entitlements.get(0), instanceOf(OutboundNetworkEntitlement.class));
        }
    }
}
