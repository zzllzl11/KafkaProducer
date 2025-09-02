package com.epozen.kafka.producer.config;

import lombok.Data;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Kafka 설정값 객체
 * 
 * @author Lee Hyeonji
 * @version 1.0
 * @since 2025-09-01 오후 04:44
 */
@ConfigurationProperties("kafka")
@Data
public class KafkaProperties {

	/** Kafka cluster URL 리스트 */
	@Value("${kafka.bootstrap.servers}")
    private String bootStrapServers;
	
	/** Kafka topic 리스트 */
	@Value("${kafka.topics}")
    private String kafkaTopics;			
}
