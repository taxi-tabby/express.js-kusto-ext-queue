import { crashes } from '../contract/crashes';
import { on } from '../support/brokers';

on('redis', crashes);
