package com.epozen.kafka.producer.service;

import java.util.Random;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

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
     * 메시지 전송
     * 
     * <p>
     * - 랜덤 지연 (1~5초)
     * - 랜덤 토픽 선택
     * - 랜덤 메시지 생성
     * </p>
     * @throws InterruptedException 
     */    
	public void sendRandomMessage() throws Exception {
        
        while (true) {

    		// 랜덤 토픽
            String topic = topics[random.nextInt(topics.length)];            
        	// 5~15 길이 메시지
        	String message = generateRandomMessage(5 + random.nextInt(10));
        	// 메시지 전송
        	kafkaTemplate.send(topic, message);
        	System.out.println("Sent message: '" + message + "' to topic: " + topic);
        	
            // 랜덤 간격으로 스레드 슬립
            try {
                
            	// 1~5초 랜덤 지연
            	int randomDelay = 1000 + random.nextInt(4000);
            	System.out.println("delay: " + randomDelay + "ms");
            	Thread.sleep(randomDelay);

            // interruption 발생 시 스레드 안전 종료
            } catch (InterruptedException e) {
                
            	break;
            }   
        }        
	}    	

    /**
     * 랜덤 메시지 생성
     * 
     * @param length 메시지 길이
     * @return 랜덤 메시지
     */
    private String generateRandomMessage(int length) throws Exception {
    	
        String chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        StringBuilder sb = new StringBuilder(length);
        for(int i = 0; i < length; i++) {
            sb.append(chars.charAt(random.nextInt(chars.length())));
        }
        return sb.toString();
    }
}
