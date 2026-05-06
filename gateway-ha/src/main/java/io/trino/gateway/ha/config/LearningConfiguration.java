/*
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
package io.trino.gateway.ha.config;

public class LearningConfiguration
{
    private boolean enabled;
    private String sqlitePath = "var/learning/query_learning.sqlite";
    private String policyVersion = "heuristic-v0";

    private boolean shadowEnabled;
    private String shadowRoutingGroup = "gpu";
    private double shadowSampleRate;
    private int shadowMaxInFlight = 1;
    private int shadowMaxRuntimeSeconds = 60;
    private boolean shadowSelectOnly = true;
    private boolean shadowOnlyWhenPrimaryRoutingGroupDiffers = true;
    private String acceleratorRelease = "unknown";

    public LearningConfiguration() {}

    public boolean isEnabled()
    {
        return enabled;
    }

    public void setEnabled(boolean enabled)
    {
        this.enabled = enabled;
    }

    public String getSqlitePath()
    {
        return sqlitePath;
    }

    public void setSqlitePath(String sqlitePath)
    {
        this.sqlitePath = sqlitePath;
    }

    public String getPolicyVersion()
    {
        return policyVersion;
    }

    public void setPolicyVersion(String policyVersion)
    {
        this.policyVersion = policyVersion;
    }

    public boolean isShadowEnabled()
    {
        return shadowEnabled;
    }

    public void setShadowEnabled(boolean shadowEnabled)
    {
        this.shadowEnabled = shadowEnabled;
    }

    public String getShadowRoutingGroup()
    {
        return shadowRoutingGroup;
    }

    public void setShadowRoutingGroup(String shadowRoutingGroup)
    {
        this.shadowRoutingGroup = shadowRoutingGroup;
    }

    public double getShadowSampleRate()
    {
        return shadowSampleRate;
    }

    public void setShadowSampleRate(double shadowSampleRate)
    {
        this.shadowSampleRate = Math.max(0.0, Math.min(1.0, shadowSampleRate));
    }

    public int getShadowMaxInFlight()
    {
        return shadowMaxInFlight;
    }

    public void setShadowMaxInFlight(int shadowMaxInFlight)
    {
        this.shadowMaxInFlight = Math.max(0, shadowMaxInFlight);
    }

    public int getShadowMaxRuntimeSeconds()
    {
        return shadowMaxRuntimeSeconds;
    }

    public void setShadowMaxRuntimeSeconds(int shadowMaxRuntimeSeconds)
    {
        this.shadowMaxRuntimeSeconds = Math.max(1, shadowMaxRuntimeSeconds);
    }

    public boolean isShadowSelectOnly()
    {
        return shadowSelectOnly;
    }

    public void setShadowSelectOnly(boolean shadowSelectOnly)
    {
        this.shadowSelectOnly = shadowSelectOnly;
    }

    public boolean isShadowOnlyWhenPrimaryRoutingGroupDiffers()
    {
        return shadowOnlyWhenPrimaryRoutingGroupDiffers;
    }

    public void setShadowOnlyWhenPrimaryRoutingGroupDiffers(boolean shadowOnlyWhenPrimaryRoutingGroupDiffers)
    {
        this.shadowOnlyWhenPrimaryRoutingGroupDiffers = shadowOnlyWhenPrimaryRoutingGroupDiffers;
    }

    public String getAcceleratorRelease()
    {
        return acceleratorRelease;
    }

    public void setAcceleratorRelease(String acceleratorRelease)
    {
        this.acceleratorRelease = acceleratorRelease;
    }
}
