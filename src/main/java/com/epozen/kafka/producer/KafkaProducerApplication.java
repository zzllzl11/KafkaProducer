package com.epozen.kafka.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

import com.epozen.kafka.producer.config.KafkaProperties;

/**
 * Kafka Producer 애플리케이션 시작점
 * 
 * @author Lee Hyeonji
 * @version 1.0
 * @since 2025-09-01 오후 04:44
 */
@SpringBootApplication
//application.properties 값을 KafkaProperties에 매핑
@EnableConfigurationProperties(value={KafkaProperties.class})
public class KafkaProducerApplication {

	public static void main(String[] args) {
		SpringApplication.run(KafkaProducerApplication.class, args);
	}

}
