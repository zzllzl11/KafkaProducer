package com.epozen.kafka.producer.config;

import lombok.RequiredArgsConstructor;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka Template 설정 및 인스턴스 생성 
 * 
 * @author Lee Hyeonji
 * @version 1.0
 * @since 2025-09-01 오후 04:44
 */
@Configuration
@RequiredArgsConstructor
public class KafkaTemplateConfig {

    private final KafkaProperties kafkaProperties;

    /**
     * Spring Kafka에서 제공하는 Producer 편의 클래스
     * 내부적으로 KafkaProducer를 감싸고 있음
     * send() 메서드를 이용해 토픽에 메시지 전송
     *  
     * @return KafkaTemplate 인스턴스
     */
    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate() {
    	
        return new KafkaTemplate<String, Object>(producerFactory());
    }

    /**
     * Kafka Producer 인스턴스 생성 팩토리
     * 설정(config)을 담는 Map을 만들어 전달
     * 
     * @return ProducerFactory 인스턴스
     */
    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        
    	Map<String, Object> config = new HashMap<>();
        
        // Kafka 클러스터 접속 주소
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.getBootStrapServers());

        // 일반 텍스트로 보낼 때
        // 메시지 키 직렬화 방식 지정
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        // 메시지 값 직렬화 방식 지정
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
 
        return new DefaultKafkaProducerFactory<String, Object>(config);
    }
}
