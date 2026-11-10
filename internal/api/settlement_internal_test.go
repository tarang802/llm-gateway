package api

import (
	"testing"

	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

func TestSettlementEstimated(t *testing.T) {
	cands := []config.Deployment{{Name: "a", PriceIn: 1000, PriceOut: 1000}, {Name: "b", PriceIn: 1000, PriceOut: 1000}}
	reported := proxy.DeploymentUsage{Deployment: "a", Usage: upstream.Usage{PromptTokens: 3, CompletionTokens: 4}, OutputText: "abcd"}
	unreported := proxy.DeploymentUsage{Deployment: "b", OutputText: "hello", EstInputTokens: 10}

	actual, _, produced, estimated := settlement(cands, []proxy.DeploymentUsage{reported})
	if actual != 7 || !produced || estimated {
		t.Fatalf("reported: actual=%d produced=%v estimated=%v", actual, produced, estimated)
	}
	actual, _, produced, estimated = settlement(cands, []proxy.DeploymentUsage{unreported})
	if actual != 15 || !produced || !estimated {
		t.Fatalf("unreported: actual=%d produced=%v estimated=%v", actual, produced, estimated)
	}
	if _, _, _, estimated = settlement(cands, []proxy.DeploymentUsage{reported, unreported}); !estimated {
		t.Fatal("mixed attempts must count as estimated")
	}
	if _, _, produced, _ = settlement(cands, nil); produced {
		t.Fatal("no attempts produced output")
	}
}
