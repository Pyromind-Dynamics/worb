package kafka

import (
	"errors"
	"log"
	"os"
	"regexp"
	"strings"
)

const eventsTopic = "worb_events_topic"

var (
	topicName      = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,249}$`)
	routeComponent = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)
)

type Route struct {
	Env     string
	Cluster string
	Topic   string
}

func RouteFromEnv() (Route, error) {
	env := strings.TrimSpace(os.Getenv("APP_ENV"))
	if env == "" {
		log.Print("kafka: WARNING: APP_ENV is unset or blank, using local")
		env = "local"
	}
	cluster := strings.TrimSpace(os.Getenv("CLUSTER_REGION"))
	if !routeComponent.MatchString(cluster) {
		return Route{}, errors.New("CLUSTER_REGION must be a non-empty cluster code when Kafka is enabled")
	}
	if !routeComponent.MatchString(env) {
		return Route{}, errors.New("APP_ENV must be a valid environment name when Kafka is enabled")
	}
	topic, custom := os.LookupEnv("WORB_KAFKA_TOPIC")
	if custom {
		topic = strings.TrimSpace(topic)
	} else {
		topic = eventsTopic
		if env != "prod" {
			topic += "_" + env
		}
		topic += "_" + cluster
	}
	if !topicName.MatchString(topic) || topic == "." || topic == ".." {
		return Route{}, errors.New("resolved Kafka topic must be a valid topic name (check WORB_KAFKA_TOPIC, APP_ENV and CLUSTER_REGION)")
	}
	return Route{Env: env, Cluster: cluster, Topic: topic}, nil
}
