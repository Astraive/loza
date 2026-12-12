package storage

import (
	"math"
	"strings"

	"github.com/astraive/loza/cortex/internal/models"
)

func computeSimilarity(a, b *models.IncidentSignature) float64 {
	var shapeSim, symptomSim, vectorSim float64

	if a.Shape != "" && b.Shape != "" {
		if a.Shape == b.Shape {
			shapeSim = 1.0
		} else if strings.Contains(a.Shape, b.Shape) || strings.Contains(b.Shape, a.Shape) {
			shapeSim = 0.7
		} else {
			shapeSim = 0.3
		}
	}

	aSymptoms := make(map[string]bool)
	bSymptoms := make(map[string]bool)
	for _, s := range a.Symptoms {
		aSymptoms[string(s)] = true
	}
	for _, s := range b.Symptoms {
		bSymptoms[string(s)] = true
	}

	intersection := 0
	unionKeys := make(map[string]struct{}, len(aSymptoms)+len(bSymptoms))
	for k := range aSymptoms {
		unionKeys[k] = struct{}{}
	}
	for k := range bSymptoms {
		unionKeys[k] = struct{}{}
		if aSymptoms[k] {
			intersection++
		}
	}
	if len(unionKeys) > 0 {
		symptomSim = float64(intersection) / float64(len(unionKeys))
	}

	if len(a.FeatureVector) > 0 && len(b.FeatureVector) > 0 {
		dotProduct := 0.0
		aMag := 0.0
		bMag := 0.0
		minLen := len(a.FeatureVector)
		if len(b.FeatureVector) < minLen {
			minLen = len(b.FeatureVector)
		}
		for i := 0; i < minLen; i++ {
			dotProduct += a.FeatureVector[i] * b.FeatureVector[i]
			aMag += a.FeatureVector[i] * a.FeatureVector[i]
			bMag += b.FeatureVector[i] * b.FeatureVector[i]
		}
		if aMag > 0 && bMag > 0 {
			vectorSim = dotProduct / (math.Sqrt(aMag) * math.Sqrt(bMag))
		}
	}

	return 0.4*shapeSim + 0.3*symptomSim + 0.3*vectorSim
}
