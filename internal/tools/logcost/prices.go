package main

// Prices are AWS list prices in us-east-1, in dollars, checked on
// 2026-12-03 against the pages each names and against the AWS Price List
// API's publication of late November 2026
// (https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/<service>/current/us-east-1/index.json).
// No free tier is applied.

const (
	checked = "2026-12-03"

	dynamoPricing   = "https://aws.amazon.com/dynamodb/pricing/on-demand/"
	s3Pricing       = "https://aws.amazon.com/s3/pricing/"
	firehosePricing = "https://aws.amazon.com/firehose/pricing/"
	lambdaPricing   = "https://aws.amazon.com/lambda/pricing/"
	apigwPricing    = "https://aws.amazon.com/api-gateway/pricing/"
)

// tier is a price that applies from a monthly quantity on.
type tier struct {
	from  float64 // in the price's unit
	price float64
}

// tiered returns the cost of qty units under tiers, sorted by from.
func tiered(qty float64, tiers []tier) float64 {
	var cost float64
	for i, t := range tiers {
		if qty <= t.from {
			break
		}
		upto := qty
		if i+1 < len(tiers) && tiers[i+1].from < qty {
			upto = tiers[i+1].from
		}
		cost += (upto - t.from) * t.price
	}
	return cost
}

var (
	// DynamoDB on demand: a write request unit writes up to 1 KB, a read
	// request unit reads up to 4 KB strongly consistent or 8 KB eventually
	// consistent.
	dynamoWRU     = 0.625 / 1e6
	dynamoRRU     = 0.125 / 1e6
	dynamoStorage = 0.25 // per GB-month

	// S3 Standard.
	s3Put     = 0.005 / 1000 // PUT, COPY, POST, LIST
	s3Get     = 0.0004 / 1000
	s3Storage = []tier{{0, 0.023}, {51200, 0.022}, {512000, 0.021}} // per GB-month

	// Firehose Direct PUT: each record is rounded up to the next 5 KB.
	firehoseIngest = []tier{{0, 0.029}, {512000, 0.025}, {2048000, 0.020}} // per GB

	// Lambda on Arm.
	lambdaRequest  = 0.20 / 1e6
	lambdaGBSecond = 0.0000133334

	// API Gateway HTTP API, metered in 512 KB increments.
	httpRequest = []tier{{0, 1.00 / 1e6}, {300e6, 0.90 / 1e6}}
)

// sources lists every price above with its page, for the ADR.
var sources = []struct{ charge, price, url string }{
	{"DynamoDB write request unit", "$0.625 per million", dynamoPricing},
	{"DynamoDB read request unit", "$0.125 per million", dynamoPricing},
	{"DynamoDB storage", "$0.25 per GB-month", dynamoPricing},
	{"S3 PUT request", "$0.005 per 1,000", s3Pricing},
	{"S3 GET request", "$0.0004 per 1,000", s3Pricing},
	{"S3 Standard storage", "$0.023 per GB-month, first 50 TB", s3Pricing},
	{"Firehose Direct PUT ingestion", "$0.029 per GB, first 500 TB, records rounded up to 5 KB", firehosePricing},
	{"Lambda request (Arm)", "$0.20 per million", lambdaPricing},
	{"Lambda duration (Arm)", "$0.0000133334 per GB-second", lambdaPricing},
	{"API Gateway HTTP API request", "$1.00 per million, first 300 million, per 512 KB", apigwPricing},
}
