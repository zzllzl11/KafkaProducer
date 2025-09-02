package com.epozen.kafka.producer.service;

import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;

/**
 * Kafka Producer Service
 * 
 * @author Lee Hyeonji
 * @version 1.0
 * @since 2025-09-01 오후 04:44
 */
@Service
public class KafkaProducerService {

	/** KafkaTemplate 인스턴스 */
    private final KafkaTemplate<String,Object> kafkaTemplate;
    
    /** 스케줄러 */
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    /** Random 인스턴스 */
    private final Random random = new Random();

    /** 메시지를 랜덤으로 전송할 Topic 리스트. application.properties에서 주입 */
    @Value("${kafka.topics}")
    private String[] topics;

    /**
     * 생성자
     * 
     * @param kafkaTemplate KafkaTemplate 인스턴스
     */
    public KafkaProducerService(KafkaTemplate<String, Object> kafkaTemplate) {
    	
        this.kafkaTemplate = kafkaTemplate;
    }
    
    /**
     * 애플리케이션 시작 시 호출되어 랜덤 메시지 전송 스케줄링 실행
     */
    @PostConstruct
    public void startRandomSchedule() {
        scheduleNext();
    }

    /**
     * 다음 메시지 전송 작업을 예약
     * 
     * <p>
     * - 1~5초 랜덤 지연 후 실행
     * - 랜덤 토픽 선택
     * - 랜덤 메시지 생성
     * - Kafka 메시지 전송
     * - 다음 메시지 전송 예약
     * </p>
     */
    private void scheduleNext() {
        
    	int randomDelay = 1000 + random.nextInt(4000); // 1~5초 랜덤
        
    	scheduler.schedule(() -> {

    		String topic = topics[random.nextInt(topics.length)]; // 랜덤 토픽 선택
            String message = generateRandomMessage(5 + random.nextInt(100)); // 5~15 길이 랜덤 메시지
            kafkaTemplate.send(topic, message); // 메시지 전송
            System.out.println("Sent message: '" + message + "' to topic: " + topic + ", next in " + randomDelay + "ms");
            scheduleNext(); // 재귀적으로 다음 실행 예약
        }, randomDelay, TimeUnit.MILLISECONDS);
    }

    /**
     * 랜덤 메시지 생성
     * 
     * @param length 메시지 길이
     * @return 랜덤 메시지
     */
    private String generateRandomMessage(int length) {
    	
        String chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        StringBuilder sb = new StringBuilder(length);
        for(int i = 0; i < length; i++) {
            sb.append(chars.charAt(random.nextInt(chars.length())));
        }
        return sb.toString();
    }
}
