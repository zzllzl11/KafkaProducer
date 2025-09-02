package com.epozen.kafka.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;

import com.epozen.kafka.producer.config.KafkaProperties;
import com.epozen.kafka.producer.service.KafkaProducerService;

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
		
        // 1. 스프링 컨테이너 초기화
        ApplicationContext context = SpringApplication.run(KafkaProducerApplication.class, args);

        // 2. KafkaProducerService Bean 가져오기
        KafkaProducerService producerService = context.getBean(KafkaProducerService.class);

        // 3. 메시지 전송 시작 (무한 루프)
        try {
        	
			producerService.sendRandomMessage();
			
		} catch (Exception e) {

			e.printStackTrace();
		}   
	}

}
